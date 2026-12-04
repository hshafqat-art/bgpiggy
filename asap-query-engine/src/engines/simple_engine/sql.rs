//! SQL query language handler for SimpleEngine.
//!
//! Contains all SQL-specific context building, pattern matching, and query dispatch.

use super::{lifted_outer_group_constraints, outer_group_matches_constraints, SimpleEngine};
use super::{QueryExecutionContext, QueryMetadata, QueryTimestamps, StoreQueryParams};
use crate::data_model::{
    AggregationIdInfo, AggregationReference, KeyByLabelValues, QueryConfig, SchemaConfig,
};
use crate::engines::query_result::{
    InstantVector, InstantVectorElement, QueryResult, RangeVectorElement,
};
use crate::precompute_operators::{
    MultipleArgAccumulator, MultipleMinMaxAccumulator, SetAggregatorAccumulator,
};
use asap_types::capability_matching::{
    compatible_agg_types, find_compatible_aggregation, required_sub_type,
};
use asap_types::query_requirements::QueryRequirements;
use asap_types::utils::normalize_spatial_filter;
use chrono::{DateTime, Utc};
use promql_utilities::data_model::KeyByLabelNames;
use promql_utilities::query_logics::enums::{AggregationType, Statistic};
use sql_utilities::ast_matching::pattern_rewrites::{
    build_derived_ratio_surrogates, build_grand_total_pct_surrogate,
    build_group_array_distinct_surrogate, build_group_by_having_count_surrogate,
    build_hidden_countif_having_surrogates, build_moas_surrogate, build_multi_aggregate_surrogates,
    build_running_total_surrogate, build_select_distinct_surrogate,
    build_two_stage_histogram_inner_surrogate, build_weekly_moas_histogram_inner_surrogate,
    find_matching_close_paren, is_bare_identifier, looks_like_moas_registered_sql,
    looks_like_moas_sql, parse_arg_agg_query, parse_bucketed_topn_query,
    parse_computed_group_by_query, parse_computed_label_shape, parse_correlated_in_subquery_query,
    parse_derived_ratio_query, parse_grand_total_pct_query, parse_group_array_distinct_query,
    parse_group_by_having_count_query, parse_hidden_countif_having_query, parse_moas_query,
    parse_multi_aggregate_query, parse_order_by_and_limit, parse_running_total_query,
    parse_select_distinct_query, parse_two_stage_histogram_query,
    parse_weekly_moas_histogram_query, rewrite_arg_agg_query, rewrite_arrayzip_edge_explode_query,
    rewrite_computed_group_by_query, rewrite_flat_token_explode_query, rewrite_lag_gap_query,
    rewrite_lag_transition_query, rewrite_raw_value_agg_query, rewrite_token_explode_query,
    rewrite_token_select_query, ArgAggMatch, GroupArrayDistinctMatch, MultiAggregateMatch,
    RatioDenominator,
};
use sql_utilities::ast_matching::spatial_filter::{
    literal_equality_lifts, remove_matching_literal_domain_guard,
};
use sql_utilities::ast_matching::{
    detect_sql_topk, SQLPatternMatcher, SQLPatternParser, SQLQuery, SqlTopk, TopkWeighting,
};
use sql_utilities::sqlhelper::{
    HavingFilter, OrderByItem, SQLBucketedCountIfQueryData, SQLQueryData,
};
use sqlparser::dialect::*;
use sqlparser::parser::Parser as parser;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::sync::OnceLock;
use tracing::{debug, info, warn};

/// Match ClickHouse's `round(Float64, N)` behavior. ClickHouse uses banker's
/// rounding for floating-point inputs, so exact half-way values go to the
/// nearest even digit rather than always away from zero.
fn clickhouse_round_float(value: f64, decimals: u32) -> f64 {
    let factor = 10f64.powi(decimals as i32);
    (value * factor).round_ties_even() / factor
}

/// Resolve one physical value state per logical bucketed output.
///
/// Temporal planning may expand each semantic aggregate into several
/// hierarchy levels. The references remain ordered by semantic output, but
/// are laid out as `[output-1 level-1, output-1 level-2, output-2 level-1,
/// ...]`. Treating the first N references as N outputs therefore binds the
/// second output to the first output's coarser temporal level. A bucketed time
/// series needs the state whose pane width exactly equals its displayed bucket
/// width; coarser levels cannot reconstruct the individual buckets.
fn bucketed_output_aggregation_refs(
    query_config: &QueryConfig,
    output_count: usize,
    bucket_ms: u64,
) -> Option<Vec<&AggregationReference>> {
    if !query_config
        .aggregations
        .iter()
        .any(|reference| reference.temporal_group.is_some())
    {
        return (query_config.aggregations.len() >= output_count).then(|| {
            query_config
                .aggregations
                .iter()
                .take(output_count)
                .collect()
        });
    }

    let mut groups: Vec<(String, Vec<&AggregationReference>)> = Vec::new();
    for (position, reference) in query_config.aggregations.iter().enumerate() {
        let group = reference
            .temporal_group
            .clone()
            .unwrap_or_else(|| format!("non-temporal-{position}"));
        if let Some((_, references)) = groups.iter_mut().find(|(name, _)| *name == group) {
            references.push(reference);
        } else {
            groups.push((group, vec![reference]));
        }
    }
    if groups.len() != output_count {
        return None;
    }

    groups
        .into_iter()
        .map(|(_, references)| {
            references
                .into_iter()
                .find(|reference| reference.temporal_level_ms == Some(bucket_ms))
        })
        .collect()
}

/// Build an exact physical-pane cover for one logical bucketed output.
///
/// A bucketed result may use finer hierarchy levels at partial boundaries,
/// but it may not use a level coarser than the displayed bucket: a six-hour
/// accumulator, for example, cannot be split back into six hourly rows.  This
/// distinction matters for online queries issued before the current logical
/// bucket has sealed.  The closed interior can use hour panes while the open
/// boundary is reconstructed from five-minute panes.
fn bucketed_output_temporal_cover(
    query_config: &QueryConfig,
    reference: &AggregationReference,
    bucket_ms: u64,
    start_ms: u64,
    end_ms: u64,
) -> Result<Option<Vec<super::temporal_cover::TemporalCoverSegment>>, String> {
    let Some(group) = reference.temporal_group.as_deref() else {
        return Ok(None);
    };
    let levels = super::temporal_cover::levels_for_group(&query_config.aggregations, group)
        .into_iter()
        .filter(|level| level.window_ms <= bucket_ms)
        .collect::<Vec<_>>();
    if levels.len() <= 1 {
        return Ok(None);
    }
    super::temporal_cover::exact_temporal_cover(start_ms, end_ms, &levels, 32).map(Some)
}

#[cfg(test)]
static LAST_CARDINALITY_KEY_CLONES: AtomicU64 = AtomicU64::new(0);
#[cfg(test)]
static LAST_CARDINALITY_HEAP_MAX: AtomicU64 = AtomicU64::new(0);
#[cfg(test)]
static LAST_FUSED_SET_GROUPS_VISITED: AtomicU64 = AtomicU64::new(0);
#[cfg(test)]
static LAST_FUSED_SET_ROWS_MATERIALIZED: AtomicU64 = AtomicU64::new(0);
#[cfg(test)]
static LAST_FUSED_SET_MEMBER_STRINGS_COPIED: AtomicU64 = AtomicU64::new(0);
#[cfg(test)]
static LAST_FUSED_MULTISUM_ROWS_AFTER_HAVING: AtomicU64 = AtomicU64::new(0);
#[cfg(test)]
static LAST_FUSED_MULTISUM_ANCHOR_GROUPS: AtomicU64 = AtomicU64::new(0);
#[cfg(test)]
static LAST_FUSED_MULTISUM_NON_ANCHOR_KEY_CLONES: AtomicU64 = AtomicU64::new(0);

/// Runtime SQL serving plan. This is the query-engine counterpart of the
/// planner's logical_plan.json. After lowering, the plan describes input
/// summaries and residual operators rather than the original query family.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SqlPlanInput {
    /// A single maintained summary/sketch referenced by a canonical SQL
    /// surrogate. The generic execution kernel resolves the concrete
    /// aggregation id from inference_config/streaming_config.
    Summary { query: String },
}

#[cfg(test)]
mod borrowed_cardinality_topk_tests {
    use super::*;
    use sql_utilities::sqlhelper::HavingOp;

    fn key(values: &[&str]) -> KeyByLabelValues {
        KeyByLabelValues::new_with_labels(values.iter().map(|v| (*v).to_string()).collect())
    }

    fn order(alias: &str, labels: &[&str], order_by: Vec<OrderByItem>) -> Arc<CardinalityRowOrder> {
        Arc::new(CardinalityRowOrder {
            aggregation_alias: Some(alias.to_string()),
            output_labels: labels.iter().map(|v| (*v).to_string()).collect(),
            order_by,
        })
    }

    #[test]
    fn small_exact_member_set_deduplicates_and_promotes() {
        let values = (0..10).map(|i| format!("origin-{i}")).collect::<Vec<_>>();
        let mut members = SmallExactMemberSet::new();
        for value in &values {
            members.insert(value);
            members.insert(value);
        }
        assert_eq!(members.len(), values.len());
        assert!(members.large.is_some());
    }

    #[test]
    fn bounded_cardinality_desc_limit_and_having() {
        let ordering = order(
            "card",
            &["prefix"],
            vec![OrderByItem {
                column: "card".into(),
                ascending: false,
            }],
        );
        let mut collector = BoundedCardinalityCollector::new(2, ordering);
        let having = HavingFilter {
            op: HavingOp::Gt,
            value: 2.0,
        };
        for (name, value) in [("a", 100.0), ("b", 2.0), ("c", 9.0), ("d", 8.0)] {
            collector.consider_after_having(&key(&[name]), value, Some(&having));
        }
        let (rows, _) = collector.finish();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].value, 100.0);
        assert_eq!(rows[1].value, 9.0);
        assert!(rows.iter().all(|row| row.value > 2.0));
    }

    #[test]
    fn bounded_cardinality_asc_limit_with_multi_column_secondary_order() {
        let ordering = order(
            "card",
            &["peer_ip", "peer_asn"],
            vec![
                OrderByItem {
                    column: "card".into(),
                    ascending: true,
                },
                OrderByItem {
                    column: "peer_asn".into(),
                    ascending: false,
                },
            ],
        );
        let mut collector = BoundedCardinalityCollector::new(3, ordering);
        for (values, value) in [
            (vec!["ip1", "10"], 2.0),
            (vec!["ip2", "30"], 1.0),
            (vec!["ip3", "20"], 1.0),
            (vec!["ip4", "40"], 3.0),
        ] {
            collector.consider(&key(&values), value);
        }
        let (rows, _) = collector.finish();
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows.iter().map(|r| r.value).collect::<Vec<_>>(),
            vec![1.0, 1.0, 2.0]
        );
        assert_eq!(rows[0].labels.labels, vec!["ip2", "30"]);
        assert_eq!(rows[1].labels.labels, vec!["ip3", "20"]);
    }

    #[test]
    fn bounded_cardinality_ties_remain_semantically_valid_and_heap_is_bounded() {
        let ordering = order(
            "card",
            &["prefix"],
            vec![OrderByItem {
                column: "card".into(),
                ascending: false,
            }],
        );
        let mut collector = BoundedCardinalityCollector::new(2, ordering);
        for name in ["a", "b", "c", "d"] {
            collector.consider(&key(&[name]), 7.0);
            assert!(collector.heap.len() <= 2);
        }
        let (rows, _) = collector.finish();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.value == 7.0));
    }

    #[test]
    fn unresolved_order_expression_is_rejected_for_full_path_fallback() {
        let ordering = order(
            "card",
            &["prefix"],
            vec![OrderByItem {
                column: "card_plus_one".into(),
                ascending: false,
            }],
        );
        assert!(!ordering.is_resolvable());
    }

    #[test]
    fn bounded_results_match_full_materialize_sort_for_safe_shape() {
        let order_by = vec![
            OrderByItem {
                column: "card".into(),
                ascending: false,
            },
            OrderByItem {
                column: "prefix".into(),
                ascending: true,
            },
        ];
        let ordering = order("card", &["prefix"], order_by.clone());
        let having = HavingFilter {
            op: HavingOp::Ge,
            value: 3.0,
        };
        let input = [("z", 9.0), ("a", 9.0), ("b", 8.0), ("c", 7.0), ("d", 2.0)];
        let mut collector = BoundedCardinalityCollector::new(3, ordering);
        let mut full: Vec<InstantVectorElement> = Vec::new();
        for (name, value) in input {
            let key = key(&[name]);
            collector.consider_after_having(&key, value, Some(&having));
            if having.op.evaluate(value, having.value) {
                full.push(InstantVectorElement::new(key, value));
            }
        }
        let (bounded, _) = collector.finish();
        let old = sort_and_truncate_instant_vector(
            full,
            &["prefix".into()],
            Some("card"),
            &order_by,
            Some(3),
        );
        let rows = |v: Vec<InstantVectorElement>| {
            v.into_iter()
                .map(|row| (row.labels.labels, row.value))
                .collect::<Vec<_>>()
        };
        assert_eq!(rows(bounded), rows(old));
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SqlResidualOp {
    Identity,
    SortLimitFilter,
    DistinctProject,
    ArgExtremum,
    Divide,
    ProjectJoin,
    PredicateFilter,
    CountIfFilter,
    RebucketHistogram,
    SemiJoin,
    OriginSetCardinality,
    PercentOfTotal,
    CumulativeSum,
    TopNPerBucket,
    BucketedCountIf,
}

fn aligned_bucket_slice(range_start_ms: i64, range_end_ms: i64, bucket_ms: i64) -> (i64, i64) {
    let label_ms = range_start_ms.div_euclid(bucket_ms) * bucket_ms;
    let slice_end_ms = (label_ms + bucket_ms).min(range_end_ms);
    (label_ms, slice_end_ms)
}

/// Map a stored physical pane to the logical bucket requested by SQL (for
/// example, a five-minute pane to its enclosing `toStartOfHour` bucket).
/// Temporal planning may answer one SQL bucket with several non-overlapping
/// panes from different hierarchy levels, so the renderer must merge by the
/// requested bucket rather than by the physical pane's timestamp.
fn logical_bucket_start(timestamp_ms: u64, bucket_ms: u64, offset_ms: u64) -> u64 {
    if bucket_ms == 0 {
        return timestamp_ms;
    }
    timestamp_ms
        .saturating_sub(offset_ms)
        .checked_div(bucket_ms)
        .unwrap_or(0)
        .saturating_mul(bucket_ms)
        .saturating_add(offset_ms)
}

#[derive(Debug, Clone)]
struct SqlServingPlan {
    inputs: Vec<SqlPlanInput>,
    residual: SqlResidualOp,
    rewritten_query: String,
    computed_group_by_alias: Option<String>,
}

/// SQL-only post-processing produced alongside a `QueryExecutionContext`:
/// rules for ordering and truncating the final result vector.
///
/// Lives outside `QueryExecutionContext` so that PromQL/Elastic engines —
/// which share that context but have no SQL-level ORDER BY / LIMIT — never
/// have to know about these fields.
#[derive(Debug, Clone, Default)]
pub struct SqlPostProcessing {
    /// Alias of the aggregate function in SELECT, e.g. `agg(v) AS p99`.
    /// Used so `ORDER BY p99` resolves to `element.value`.
    pub aggregation_alias: Option<String>,
    /// `ORDER BY` items in source order. Empty when no ORDER BY clause is present.
    pub order_by: Vec<OrderByItem>,
    /// `LIMIT N`. None when no LIMIT clause is present.
    pub limit: Option<u64>,
    /// `HAVING <aggregation_alias> <op> <literal>` - filters groups by the
    /// aggregate's own computed value (`element.value`) before ORDER BY /
    /// LIMIT are applied, matching SQL's own evaluation order.
    pub having: Option<HavingFilter>,
}

#[derive(Debug)]
struct CardinalityRowOrder {
    aggregation_alias: Option<String>,
    output_labels: Vec<String>,
    order_by: Vec<OrderByItem>,
}

impl CardinalityRowOrder {
    fn compare(&self, av: f64, ak: &KeyByLabelValues, bv: f64, bk: &KeyByLabelValues) -> Ordering {
        for item in &self.order_by {
            let ord = if self.aggregation_alias.as_deref() == Some(item.column.as_str()) {
                av.partial_cmp(&bv).unwrap_or(Ordering::Equal)
            } else if let Some(idx) = self.output_labels.iter().position(|n| n == &item.column) {
                let a = ak.labels.get(idx).map(String::as_str).unwrap_or("");
                let b = bk.labels.get(idx).map(String::as_str).unwrap_or("");
                match (a.parse::<f64>(), b.parse::<f64>()) {
                    (Ok(an), Ok(bn)) => an.partial_cmp(&bn).unwrap_or(Ordering::Equal),
                    _ => a.cmp(b),
                }
            } else {
                Ordering::Equal
            };
            let ord = if item.ascending { ord } else { ord.reverse() };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    }

    fn is_resolvable(&self) -> bool {
        !self.order_by.is_empty()
            && self.order_by.iter().all(|item| {
                self.aggregation_alias.as_deref() == Some(item.column.as_str())
                    || self.output_labels.iter().any(|name| name == &item.column)
            })
    }
}

#[derive(Debug)]
struct RankedCardinalityRow {
    key: KeyByLabelValues,
    value: f64,
    order: Arc<CardinalityRowOrder>,
}

impl PartialEq for RankedCardinalityRow {
    fn eq(&self, other: &Self) -> bool {
        self.order
            .compare(self.value, &self.key, other.value, &other.key)
            == Ordering::Equal
    }
}

impl Eq for RankedCardinalityRow {}

impl PartialOrd for RankedCardinalityRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RankedCardinalityRow {
    fn cmp(&self, other: &Self) -> Ordering {
        // The SQL comparator returns Less for the row that should appear
        // earlier. BinaryHeap keeps the greatest element at the root, which
        // therefore becomes the worst retained row and is cheap to replace.
        self.order
            .compare(self.value, &self.key, other.value, &other.key)
    }
}

struct BoundedCardinalityCollector {
    heap: BinaryHeap<RankedCardinalityRow>,
    limit: usize,
    order: Arc<CardinalityRowOrder>,
    key_clones: usize,
}

/// Exact distinct counter optimized for the cardinalities seen in BGP origin
/// sets. Almost every prefix has one origin and only a small minority has more
/// than a handful. Allocating a HashSet for every prefix made q022 spend most
/// of its time in allocation and hashing even when all panes repeated the same
/// origin. Keep the common case in a tiny vector and promote only genuinely
/// large sets.
struct SmallExactMemberSet<'a> {
    small: Vec<&'a str>,
    large: Option<HashSet<&'a str>>,
}

impl<'a> SmallExactMemberSet<'a> {
    const INLINE_LIMIT: usize = 8;

    fn new() -> Self {
        Self {
            small: Vec::with_capacity(2),
            large: None,
        }
    }

    fn insert(&mut self, value: &'a str) {
        if value.is_empty() {
            return;
        }
        if let Some(large) = &mut self.large {
            large.insert(value);
            return;
        }
        if self.small.contains(&value) {
            return;
        }
        if self.small.len() < Self::INLINE_LIMIT {
            self.small.push(value);
            return;
        }
        let mut large = HashSet::with_capacity(Self::INLINE_LIMIT * 2);
        large.extend(self.small.drain(..));
        large.insert(value);
        self.large = Some(large);
    }

    fn len(&self) -> usize {
        self.large.as_ref().map_or(self.small.len(), HashSet::len)
    }
}

impl BoundedCardinalityCollector {
    fn new(limit: usize, order: Arc<CardinalityRowOrder>) -> Self {
        Self {
            heap: BinaryHeap::with_capacity(limit),
            limit,
            order,
            key_clones: 0,
        }
    }

    fn consider(&mut self, key: &KeyByLabelValues, value: f64) {
        let should_insert = self.heap.len() < self.limit
            || self.heap.peek().is_some_and(|worst| {
                self.order.compare(value, key, worst.value, &worst.key) == Ordering::Less
            });
        if !should_insert {
            return;
        }
        if self.heap.len() == self.limit {
            self.heap.pop();
        }
        self.key_clones += 1;
        self.heap.push(RankedCardinalityRow {
            key: key.clone(),
            value,
            order: Arc::clone(&self.order),
        });
    }

    fn consider_after_having(
        &mut self,
        key: &KeyByLabelValues,
        value: f64,
        having: Option<&HavingFilter>,
    ) {
        if having.is_some_and(|filter| !filter.op.evaluate(value, filter.value)) {
            return;
        }
        self.consider(key, value);
    }

    fn finish(self) -> (Vec<InstantVectorElement>, usize) {
        let mut rows = self.heap.into_vec();
        rows.sort_by(|a, b| self.order.compare(a.value, &a.key, b.value, &b.key));
        (
            rows.into_iter()
                .map(|row| InstantVectorElement::new(row.key, row.value))
                .collect(),
            self.key_clones,
        )
    }
}

impl SqlPostProcessing {
    fn from_query_data(query_data: &SQLQueryData) -> Self {
        Self {
            aggregation_alias: query_data.aggregation_alias.clone(),
            order_by: query_data.order_by.clone(),
            limit: query_data.limit,
            having: query_data.having.clone(),
        }
    }

    /// Returns `true` when there's no filtering, ordering, or truncation to
    /// apply, so the caller can short-circuit any deconstruction of the
    /// result.
    fn is_noop(&self) -> bool {
        self.order_by.is_empty() && self.limit.is_none() && self.having.is_none()
    }

    /// Apply HAVING + ORDER BY + LIMIT to a `QueryResult`, in that order -
    /// HAVING filters groups by their aggregate value first, then the
    /// survivors are sorted and truncated. Only `QueryResult::Vector` is
    /// rewritten; matrices pass through unchanged (range queries don't flow
    /// through `handle_query_sql`).
    pub fn apply(&self, output_labels: &KeyByLabelNames, result: QueryResult) -> QueryResult {
        if self.is_noop() {
            return result;
        }
        match result {
            QueryResult::Vector(InstantVector {
                mut values,
                timestamp,
                has_value,
            }) => {
                if let Some(having) = &self.having {
                    values.retain(|e| having.op.evaluate(e.value, having.value));
                }
                let values = sort_and_truncate_instant_vector(
                    values,
                    &output_labels.labels,
                    self.aggregation_alias.as_deref(),
                    &self.order_by,
                    self.limit,
                );
                QueryResult::Vector(InstantVector {
                    values,
                    timestamp,
                    has_value,
                })
            }
            other => other,
        }
    }
}

/// Sort and truncate a `Vec<InstantVectorElement>` per `ORDER BY` / `LIMIT`.
///
/// Each `OrderByItem.column` resolves to either:
///   * the aggregate alias → compare by `element.value`
///   * a `label_names` entry → compare lexicographically by `element.labels[idx]`
///
/// Items that don't match either category are silently skipped (the SQL parser
/// already rejects unknown identifiers, so reaching this branch indicates only
/// a mismatch between schema config and runtime labels). When `order_by` is
/// empty and `limit` is `None`, the result vector is returned unchanged.
fn sort_and_truncate_instant_vector(
    mut results: Vec<InstantVectorElement>,
    label_names: &[String],
    aggregation_alias: Option<&str>,
    order_by: &[OrderByItem],
    limit: Option<u64>,
) -> Vec<InstantVectorElement> {
    if !order_by.is_empty() {
        // Pre-resolve each ORDER BY key once. KeyByLabelNames::new sorts the names
        // alphabetically and InstantVectorElement.labels is parallel to that vector,
        // so positional indexing is sound.
        let resolved: Vec<(Option<usize>, bool)> = order_by
            .iter()
            .filter_map(|item| {
                if aggregation_alias == Some(item.column.as_str()) {
                    Some((None, item.ascending))
                } else {
                    label_names
                        .iter()
                        .position(|n| n == &item.column)
                        .map(|i| (Some(i), item.ascending))
                }
            })
            .collect();

        results.sort_by(|a, b| {
            for &(target, asc) in &resolved {
                let ord = match target {
                    None => a
                        .value
                        .partial_cmp(&b.value)
                        .unwrap_or(std::cmp::Ordering::Equal),
                    Some(idx) => {
                        let av = a.labels.labels.get(idx).map(String::as_str).unwrap_or("");
                        let bv = b.labels.labels.get(idx).map(String::as_str).unwrap_or("");
                        // Numeric-if-both-parse, else lexicographic - a
                        // label ORDER BY on a computed integer column (e.g.
                        // `length(splitByChar(...))`) needs "2" before
                        // "10", which plain string comparison gets wrong.
                        match (av.parse::<f64>(), bv.parse::<f64>()) {
                            (Ok(an), Ok(bn)) => {
                                an.partial_cmp(&bn).unwrap_or(std::cmp::Ordering::Equal)
                            }
                            _ => av.cmp(bv),
                        }
                    }
                };
                let ord = if asc { ord } else { ord.reverse() };
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        });
    }

    if let Some(limit) = limit {
        results.truncate(limit as usize);
    }

    results
}

/// True when `query_filter` differs from a maintained state's filter only by
/// one literal equality whose column is a physical grouping dimension. This
/// is the exact contract emitted by the planner's predicate-sharing pass.
fn literal_filter_refines_grouped_state(
    query_filter: &str,
    state_filter: &str,
    grouping_labels: &KeyByLabelNames,
    aggregated_labels: &KeyByLabelNames,
) -> bool {
    let raw_state_filter = state_filter;
    let state_filter = normalize_spatial_filter(raw_state_filter);
    // `QueryRequirements` stores filters through the legacy PromQL
    // normalizer, which wraps SQL predicates in `{...}`.  The SQL predicate
    // parser expects the original WHERE-clause expression, so unwrap only
    // that synthetic outer pair before proving the literal lift.
    let query_filter = query_filter.trim();
    let query_filter = query_filter
        .strip_prefix('{')
        .and_then(|filter| filter.strip_suffix('}'))
        .unwrap_or(query_filter);
    literal_equality_lifts(query_filter)
        .into_iter()
        .any(|(column, literal, remainder)| {
            let physical_dimension = grouping_labels.labels.contains(&column)
                || aggregated_labels.labels.contains(&column);
            let exact_base_match = normalize_spatial_filter(&remainder) == state_filter;
            let bounded_base_match =
                remove_matching_literal_domain_guard(raw_state_filter, &column, &literal)
                    .is_some_and(|bounded_remainder| {
                        normalize_spatial_filter(&bounded_remainder)
                            == normalize_spatial_filter(&remainder)
                    });
            physical_dimension && (exact_base_match || bounded_base_match)
        })
}

/// Rewrite logical serving requirements to the physical shape selected by a
/// planner-scoped predicate-sharing registration.
///
/// Global capability matching must stay strict: an arbitrary broader state
/// cannot answer a filtered query.  Inside a `QueryConfig`, however, the
/// planner has explicitly registered the query against a state that lifted
/// one literal predicate into a physical grouping dimension.  Once that
/// relationship is proven, matching must use the physical labels/filter so
/// presentation rewrites (notably AVG -> SUM + COUNT) can recover the same
/// registration.
fn requirements_for_planner_scoped_shared_state(
    requirements: &QueryRequirements,
    scoped_configs: &HashMap<u64, asap_types::aggregation_config::AggregationConfig>,
    raw_query_filter: Option<&str>,
) -> QueryRequirements {
    let mut scoped_requirements = requirements.clone();
    let Some(statistic) = requirements.statistics.first().copied() else {
        return scoped_requirements;
    };
    let compatible_types = compatible_agg_types(statistic);
    let required_sub_type = required_sub_type(statistic);
    let Some(shared_config) = scoped_configs.values().find(|config| {
        compatible_types.contains(&config.aggregation_type)
            && required_sub_type.is_none_or(|sub_type| {
                config.aggregation_sub_type.is_empty() || config.aggregation_sub_type == sub_type
            })
            && literal_filter_refines_grouped_state(
                raw_query_filter.unwrap_or(&requirements.spatial_filter_normalized),
                &config.spatial_filter,
                &config.grouping_labels,
                &config.aggregated_labels,
            )
    }) else {
        return scoped_requirements;
    };

    scoped_requirements.grouping_labels =
        if matches!(statistic, Statistic::Topk | Statistic::Cardinality) {
            shared_config.grouping_labels.clone()
        } else {
            shared_config
                .grouping_labels
                .union(&shared_config.aggregated_labels)
        };
    scoped_requirements.spatial_filter_normalized = shared_config.spatial_filter_normalized.clone();
    scoped_requirements
}

/// Return the literal equality requested for one column, if present.
///
/// This intentionally uses the canonical spatial-filter parser rather than
/// string matching so dedicated SQL fast paths enforce the same residual
/// contract as the generic executor.
fn literal_filter_value(spatial_filter: &str, column: &str) -> Option<String> {
    literal_equality_lifts(spatial_filter)
        .into_iter()
        .find_map(|(candidate, literal, _)| (candidate == column).then_some(literal))
}

/// Literal predicates whose columns live inside a keyed accumulator.
fn literal_constraints_for_labels(
    spatial_filter: &str,
    aggregated_labels: &KeyByLabelNames,
) -> Vec<(usize, String)> {
    let mut constraints: Vec<(usize, String)> = literal_equality_lifts(spatial_filter)
        .into_iter()
        .filter_map(|(column, literal, _)| {
            aggregated_labels
                .labels
                .iter()
                .position(|label| label == &column)
                .map(|index| (index, literal))
        })
        .collect();

    // The SQL surface commonly spells an origin-AS equality as a terminal
    // AS-path regex.  The planner lowers that expression to the computed
    // `origin_as` physical label before predicate sharing, so serving must
    // recover the same literal when filtering the shared keyed state.
    static TERMINAL_ORIGIN: OnceLock<regex::Regex> = OnceLock::new();
    let terminal_origin = TERMINAL_ORIGIN.get_or_init(|| {
        regex::Regex::new(r"(?i)match\s*\(\s*as_path\s*,\s*'\(\^\|\s\)([0-9]+)\$'\s*\)")
            .expect("terminal AS-path regex must compile")
    });
    if let Some(captures) = terminal_origin.captures(spatial_filter) {
        if let (Some(index), Some(value)) = (
            aggregated_labels
                .labels
                .iter()
                .position(|label| label == "origin_as"),
            captures.get(1),
        ) {
            if !constraints.iter().any(|(candidate, _)| *candidate == index) {
                constraints.push((index, value.as_str().to_string()));
            }
        }
    }

    constraints
}

fn key_matches_literal_constraints(
    key: &KeyByLabelValues,
    constraints: &[(usize, String)],
) -> bool {
    constraints
        .iter()
        .all(|(index, expected)| key.labels.get(*index) == Some(expected))
}

#[cfg(test)]
mod predicate_sharing_match_tests {
    use super::*;
    use asap_types::aggregation_config::AggregationConfig;
    use asap_types::enums::WindowType;

    fn shared_config(
        id: u64,
        aggregation_type: AggregationType,
        sub_type: &str,
        metric: &str,
        lifted_label: &str,
        state_filter: &str,
    ) -> AggregationConfig {
        AggregationConfig {
            aggregation_id: id,
            aggregation_type,
            aggregation_sub_type: sub_type.into(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::new(vec![lifted_label.into()]),
            aggregated_labels: KeyByLabelNames::empty(),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 300_000,
            slide_interval_ms: 300_000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: state_filter.into(),
            spatial_filter_normalized: normalize_spatial_filter(state_filter),
            metric: metric.into(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some("bgp_updates".into()),
            value_column: None,
        }
    }

    #[test]
    fn literal_refinement_requires_the_lifted_physical_dimension() {
        let query = "collector = 'rrc00' AND operation = 'A' AND prefix = '192.0.2.0/24'";
        let state = "collector = 'rrc00' AND operation = 'A'";
        assert!(literal_filter_refines_grouped_state(
            query,
            state,
            &KeyByLabelNames::new(vec!["prefix".into()]),
            &KeyByLabelNames::empty(),
        ));
        assert!(literal_filter_refines_grouped_state(
            query,
            "collector = 'rrc00' AND operation = 'A' AND prefix IN ('10.0.0.0/8', '192.0.2.0/24')",
            &KeyByLabelNames::new(vec!["prefix".into()]),
            &KeyByLabelNames::empty(),
        ));
        assert!(!literal_filter_refines_grouped_state(
            "collector = 'rrc00' AND operation = 'A' AND prefix = '203.0.113.0/24'",
            "collector = 'rrc00' AND operation = 'A' AND prefix IN ('10.0.0.0/8', '192.0.2.0/24')",
            &KeyByLabelNames::new(vec!["prefix".into()]),
            &KeyByLabelNames::empty(),
        ));
        assert_eq!(
            literal_filter_value(query, "prefix").as_deref(),
            Some("192.0.2.0/24")
        );
        assert!(key_matches_literal_constraints(
            &KeyByLabelValues::new_with_labels(vec!["192.0.2.0/24".into()]),
            &literal_constraints_for_labels(query, &KeyByLabelNames::new(vec!["prefix".into()]),)
        ));
        assert!(!literal_filter_refines_grouped_state(
            query,
            state,
            &KeyByLabelNames::empty(),
            &KeyByLabelNames::empty(),
        ));
        assert!(literal_filter_refines_grouped_state(
            query,
            state,
            &KeyByLabelNames::empty(),
            &KeyByLabelNames::new(vec!["prefix".into()]),
        ));
    }

    #[test]
    fn scoped_shared_count_matches_a_literal_filtered_registration() {
        let metric = "bgp.__event_count__";
        let state_filter = "collector = 'rrc00'";
        let query_filter = "collector = 'rrc00' AND prefix = '192.0.2.0/24'";
        let configs = HashMap::from([(
            1,
            shared_config(
                1,
                AggregationType::MultipleSum,
                "count",
                metric,
                "prefix",
                state_filter,
            ),
        )]);
        let requirements = QueryRequirements {
            metric: metric.into(),
            statistics: vec![Statistic::Count],
            data_range_ms: 3_600_000,
            grouping_labels: KeyByLabelNames::empty(),
            spatial_filter_normalized: normalize_spatial_filter(query_filter),
            topk_count_events: None,
            topk_labels: None,
            allow_unfiltered_summary: false,
        };

        assert!(literal_filter_refines_grouped_state(
            query_filter,
            state_filter,
            &KeyByLabelNames::new(vec!["prefix".into()]),
            &KeyByLabelNames::empty(),
        ));
        assert!(find_compatible_aggregation(&configs, &requirements).is_none());
        let scoped = requirements_for_planner_scoped_shared_state(
            &requirements,
            &configs,
            Some(query_filter),
        );
        assert_eq!(scoped.grouping_labels.labels, vec!["prefix"]);
        assert_eq!(
            scoped.spatial_filter_normalized,
            normalize_spatial_filter(state_filter)
        );
        assert!(find_compatible_aggregation(&configs, &scoped).is_some());
    }

    #[test]
    fn scoped_shared_average_keeps_sum_and_count_paired() {
        let metric = "bgp.computed_split_length_as_path";
        // Keep the function-call comma from the production q013 predicate in
        // this regression.  The legacy requirements normalizer treats commas
        // as label separators, so planner-scoped matching must use the raw SQL
        // WHERE expression rather than its lossy normalized representation.
        let state_filter =
            "collector = 'rrc00' AND operation = 'A' AND match(as_path, '(^| )16509$')";
        let query_filter = "collector = 'rrc00' AND operation = 'A' AND match(as_path, '(^| )16509$') AND prefix = '192.0.2.0/24'";
        let configs = HashMap::from([
            (
                5,
                shared_config(
                    5,
                    AggregationType::MultipleSum,
                    "sum",
                    metric,
                    "prefix",
                    state_filter,
                ),
            ),
            (
                6,
                shared_config(
                    6,
                    AggregationType::MultipleSum,
                    "count",
                    metric,
                    "prefix",
                    state_filter,
                ),
            ),
        ]);
        assert!(literal_filter_refines_grouped_state(
            query_filter,
            state_filter,
            &KeyByLabelNames::new(vec!["prefix".into()]),
            &KeyByLabelNames::empty(),
        ));
        // AVG is executed as two independent SUM and COUNT branches. Verify
        // each rewritten branch recovers its matching planner registration.
        for (statistic, expected_id) in [(Statistic::Sum, 5), (Statistic::Count, 6)] {
            let requirements = QueryRequirements {
                metric: metric.into(),
                statistics: vec![statistic],
                data_range_ms: 3_600_000,
                grouping_labels: KeyByLabelNames::empty(),
                spatial_filter_normalized: normalize_spatial_filter(query_filter),
                topk_count_events: None,
                topk_labels: None,
                allow_unfiltered_summary: false,
            };
            assert!(find_compatible_aggregation(&configs, &requirements).is_none());
            let scoped = requirements_for_planner_scoped_shared_state(
                &requirements,
                &configs,
                Some(query_filter),
            );
            let matched = find_compatible_aggregation(&configs, &scoped)
                .expect("planner-scoped AVG branch should remain compatible");
            assert_eq!(matched.aggregation_id_for_value, expected_id);
        }
    }
}

impl SimpleEngine {
    /// Finds the query configuration for a SQL query using structural pattern matching.
    ///
    /// Unlike `find_query_config` (which does exact string comparison), this method parses
    /// each template in query_configs and compares it structurally against the incoming
    /// query_data — ignoring absolute timestamps and comparing only metric, aggregation,
    /// labels, time column name, and duration.
    fn find_query_config_sql(&self, query_data: &SQLQueryData) -> Option<QueryConfig> {
        let ic = self.inference_config.read().unwrap();
        let schema = match &ic.schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            _ => return None,
        };

        let parsed_configs: Vec<(&QueryConfig, SQLQueryData)> = ic
            .query_configs
            .iter()
            .filter_map(|config| {
                let template_statements =
                    parser::parse_sql(&GenericDialect {}, config.query.as_str()).ok()?;
                let template_data =
                    SQLPatternParser::new(&schema, 0.0).parse_query(&template_statements)?;
                Some((config, template_data))
            })
            .collect();

        // A workload plan can intentionally maintain two representations of
        // the same logical aggregate, such as an exact grouped count and a
        // CMS+heap top-k. Prefer the exact planner-emitted surrogate match so
        // query-config order cannot replace its selected physical state.
        // Retain the broader structural match as the second pass for queries
        // that differ only in harmless presentation details.
        parsed_configs
            .iter()
            .find(|(_, template)| query_data.matches_registered_query(template))
            .or_else(|| {
                parsed_configs
                    .iter()
                    .find(|(_, template)| query_data.matches_sql_pattern(template))
            })
            .map(|(config, _)| (*config).clone())
    }

    /// Recover a planner-scoped query registration from semantic serving
    /// requirements when SQL presentation rewrites prevent structural query
    /// matching. Returning the scoped registration is essential for temporal
    /// plans: global capability matching can choose one compatible physical
    /// state, but it cannot recover the other levels in that query's temporal
    /// group.
    fn find_query_config_for_requirements(
        &self,
        requirements: &QueryRequirements,
        raw_query_filter: Option<&str>,
    ) -> Option<QueryConfig> {
        let inference = self.inference_config.read().unwrap();
        let streaming = self.streaming_config.read().unwrap().clone();

        inference.query_configs.iter().find_map(|query_config| {
            let scoped = query_config
                .aggregations
                .iter()
                .filter_map(|reference| {
                    streaming
                        .get_aggregation_config(reference.aggregation_id)
                        .cloned()
                        .map(|config| (reference.aggregation_id, config))
                })
                .collect::<HashMap<_, _>>();
            if scoped.len() != query_config.aggregations.len() {
                return None;
            }
            let scoped_requirements = requirements_for_planner_scoped_shared_state(
                requirements,
                &scoped,
                raw_query_filter,
            );
            find_compatible_aggregation(&scoped, &scoped_requirements).map(|_| query_config.clone())
        })
    }

    /// Preserve the end timestamp written in the SQL predicate.
    ///
    /// SQL ranges are explicit event-time contracts. The physical ingestion
    /// batch can be coarser than a dashboard cadence (for example five-minute
    /// MRT files serving a one-minute rolling panel), so snapping this value to
    /// the ingestion interval silently serves an older range. Physical-pane
    /// alignment belongs in `create_store_query_plan`; hierarchical plans use
    /// their finest configured level to cover the exact logical range.
    fn align_end_timestamp_sql(&self, end_timestamp: u64) -> u64 {
        end_timestamp
    }

    /// Extracts quantile parameter from SQL match result
    fn extract_quantile_param_sql(&self, match_result: &SQLQuery) -> Option<String> {
        match_result
            .query_data
            .first()
            .map(|data| data.aggregation_info.get_args()[0].to_string())
    }

    /// Builds query kwargs for SQL queries
    fn build_query_kwargs_sql(
        &self,
        statistic: &Statistic,
        match_result: &SQLQuery,
    ) -> Result<HashMap<String, String>, String> {
        let mut query_kwargs = HashMap::new();

        if *statistic == Statistic::Quantile {
            let quantile = self
                .extract_quantile_param_sql(match_result)
                .ok_or_else(|| "Missing quantile parameter for quantile query".to_string())?;
            query_kwargs.insert("quantile".to_string(), quantile);
        }
        // Note: SQL doesn't support topk limiting yet

        Ok(query_kwargs)
    }

    /// Extract QueryRequirements from a parsed SQL match result.
    /// Used as the fallback path when no query_configs entry is found.
    ///
    /// `data_range_ms` is always the query's own requested duration: for a
    /// single-scrape-interval query this equals `data_ingestion_interval_ms`
    /// by construction (that's exactly the matcher's classification
    /// boundary), so this is a plain identity, not a special case.
    fn get_sql_aggregation_id_info_from_query_config(
        &self,
        query_config: &QueryConfig,
        requirements: &QueryRequirements,
        raw_query_filter: Option<&str>,
    ) -> Result<AggregationIdInfo, String> {
        // A single reference has no ambiguity.  Two or more references can
        // represent distinct physical roles for one original query (most
        // notably the SUM and COUNT inputs of AVG).  Resolve those roles
        // against the registered, planner-selected states instead of falling
        // back to the legacy "key plus value" positional interpretation.
        if query_config.aggregations.len() == 1 {
            return self.get_aggregation_id_info(query_config);
        }

        let sc = self.streaming_config.read().unwrap().clone();
        let mut scoped_configs = HashMap::new();
        for aggregation in &query_config.aggregations {
            let Some(config) = sc.get_aggregation_config(aggregation.aggregation_id) else {
                return Err(format!(
                    "No streaming config for aggregation_id {}",
                    aggregation.aggregation_id
                ));
            };
            scoped_configs.insert(aggregation.aggregation_id, config.clone());
        }

        // A predicate-shared registration deliberately has a broader state
        // filter and one extra physical grouping dimension.  Capability
        // matching remains strict globally; only this planner-scoped query
        // registration may substitute the physical labels/filter after we
        // prove that the query is a literal refinement of that state.
        let scoped_requirements = requirements_for_planner_scoped_shared_state(
            requirements,
            &scoped_configs,
            raw_query_filter,
        );

        let mut resolved = find_compatible_aggregation(&scoped_configs, &scoped_requirements)
            .ok_or_else(|| {
                format!(
                "Query config with {} aggregations had no compatible scoped aggregation for {:?}",
                query_config.aggregations.len(),
                requirements.statistics
            )
            })?;

        let levels_for = |selected_id: u64| -> Vec<(u64, u64)> {
            let Some(group) = query_config
                .aggregations
                .iter()
                .find(|reference| reference.aggregation_id == selected_id)
                .and_then(|reference| reference.temporal_group.as_deref())
            else {
                return Vec::new();
            };
            let mut levels =
                super::temporal_cover::levels_for_group(&query_config.aggregations, group)
                    .into_iter()
                    .map(|level| (level.aggregation_id, level.window_ms))
                    .collect::<Vec<_>>();
            levels.sort_by_key(|(_, width)| *width);
            levels.dedup_by_key(|(_, width)| *width);
            levels
        };
        resolved.temporal_levels_for_key = levels_for(resolved.aggregation_id_for_key);
        resolved.temporal_levels_for_value = levels_for(resolved.aggregation_id_for_value);
        Ok(resolved)
    }

    fn build_query_requirements_sql(
        &self,
        match_result: &SQLQuery,
        topk: Option<SqlTopk>,
        spatial_filter: Option<&str>,
    ) -> QueryRequirements {
        let query_data = match_result
            .outer_data()
            .expect("build_query_requirements_sql called on valid SQLQuery");
        // AggregationConfig.metric is derived as "{table_name}.{value_column}"
        // for SQL configs (see aggregation_config.rs's from_yaml deserialization,
        // "Derive metric from table_name.value_column for internal use") - the
        // bare table name query_data.metric alone never matches any registered
        // config here, so every capability-matching lookup for a SQL query
        // failed with "no compatible aggregation found" regardless of shape.
        //
        // query_data.metric is already the right table name for both cases.
        // For a plain COUNT it's the real table unchanged. For an aggregation
        // over a non-value column (uniqExact(prefix), quantile over a derived
        // length, etc.), rewrite_raw_value_agg_query (called earlier, in
        // build_query_execution_context_sql_with_post_processing) already
        // rewrote this query's FROM clause to the synthetic
        // "derived_value_{col}_{table}" surrogate table before it was parsed
        // into match_result - see that function's doc comment. Re-deriving
        // "derived_value_{col}_{table}" here from an already-derived
        // query_data.metric double-prefixes it
        // (derived_value_x_derived_value_x_table), which is exactly why the
        // capability-matching lookup still failed after the first attempt at
        // this fix.
        let value_column_name = query_data.aggregation_info.get_value_column_name();
        let metric = format!("{}.{}", query_data.metric, value_column_name);

        let statistic_name = query_data.aggregation_info.get_name().to_lowercase();

        // For top-k the requirement is `Statistic::Topk` (→ CountMinSketchWithHeap)
        // and the grouping is empty: the GROUP BY column is the sketch's
        // *aggregated* (heavy-hitter) dimension, held inside one sketch per
        // window, not a precompute partition key.
        let is_topk = topk.is_some();
        let statistics: Vec<Statistic> = if is_topk {
            vec![Statistic::Topk]
        } else {
            Self::parse_single_statistic(&statistic_name)
                .into_iter()
                .collect()
        };

        let data_range_ms = (query_data.time_info.clone().get_duration() * 1000.0).round() as u64;

        let grouping_labels = if is_topk {
            KeyByLabelNames::empty()
        } else {
            KeyByLabelNames::new(query_data.labels.clone().into_iter().collect())
        };

        QueryRequirements {
            metric,
            statistics,
            data_range_ms,
            grouping_labels,
            // Was hardcoded to normalize_spatial_filter("") regardless of the
            // query's actual filter, so spatial_filter_compatible always
            // rejected any config with a non-empty registered filter (i.e.
            // virtually every real query, since almost all of them filter on
            // `collector = '...'`). Can't be recovered from `query_data` above
            // (that's match_result.outer_data(), the PATTERN-flattened view -
            // query_info_to_pattern's flatten_query_info step drops
            // spatial_filter entirely when building it) - the caller must
            // pass the original, unflattened query's filter through instead.
            spatial_filter_normalized: normalize_spatial_filter(spatial_filter.unwrap_or("")),
            // COUNT top-k needs a `count_events: true` sketch; SUM top-k needs a
            // `count_events: false` (value-weighted) one. This disambiguates two
            // CountMinSketchWithHeap configs on the same metric during matching.
            topk_count_events: topk.map(|t| t.count_events()),
            topk_labels: topk
                .map(|_| KeyByLabelNames::new(query_data.labels.clone().into_iter().collect())),
            allow_unfiltered_summary: false,
        }
    }

    pub fn handle_query_sql(
        &self,
        query: String,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        if let Some(result) = self.try_execute_partition_reused_count_topk(&query, time) {
            return Some(result);
        }
        let plan = self.lower_sql_serving_plan(&query, time);
        debug!(?plan, "lowered SQL query to serving plan");
        self.execute_sql_serving_plan(&plan, &query, time)
    }

    /// Re-score a bounded COUNT top-k candidate heap from already-maintained
    /// exact BGP announcement/withdrawal branches. Workloads that also contain
    /// a composite churn panel maintain these A/W MultipleSum states anyway;
    /// reusing them makes `count(*) = countIf(A) + countIf(W)` exact for the
    /// heap candidates without adding state or enumerating the full keyspace.
    /// If compatible exact sibling registrations are absent, return `None`
    /// and leave the ordinary CMS serving path unchanged.
    fn try_execute_partition_reused_count_topk(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        if parse_multi_aggregate_query(query).is_some() {
            return None;
        }
        let lower = query.to_ascii_lowercase();
        if !lower.contains("bgp_updates") || !lower.contains("count(*)") {
            return None;
        }
        let schema = match &self.inference_config.read().ok()?.schema {
            SchemaConfig::SQL(schema) | SchemaConfig::ElasticSQL(schema) => schema.clone(),
            _ => return None,
        };
        let statements = parser::parse_sql(&GenericDialect {}, query).ok()?;
        let query_data = SQLPatternParser::new(&schema, time).parse_query(&statements)?;
        let topk = detect_sql_topk(&query_data)?;
        if !topk.count_events() {
            return None;
        }
        // A/W partition reuse is valid only when the requested result key is
        // the same prefix key maintained by the composite churn summaries.
        // Other COUNT top-k shapes (MED, peer ASN, communities, ...) may find
        // the same outer filter but have a different key domain; synthesizing
        // A/W branches for them would join incompatible states.
        if query_data.labels.len() != 1 || !query_data.labels.contains("prefix") {
            return None;
        }

        // This optimization exists to repair the estimates of a bounded CMS
        // candidate heap from exact A/W sibling summaries.  Do not dispatch
        // by SQL shape alone: the planner may instead select an exact
        // MultipleSum registration (notably a predicate-shared state whose
        // outer peer_asn group must be filtered before ranking).  In that
        // case the ordinary exact serving plan is both sufficient and the
        // only path that preserves the lifted resource predicate.
        let primary = self.build_query_execution_context_sql(query.to_string(), time)?;
        if primary.agg_info.aggregation_type_for_value != AggregationType::CountMinSketchWithHeap {
            return None;
        }

        let from_position = lower.find(" from ")?;
        let synthetic = format!(
            "{}, countIf(operation = 'A') AS __partition_announcements, \
             countIf(operation = 'W') AS __partition_withdrawals{}",
            &query[..from_position],
            &query[from_position..]
        );
        let (joined_labels, joined_result) =
            self.handle_multi_aggregate_sql(&synthetic, None, time)?;
        // The multi-aggregate result stores every aggregate except the final
        // one as label columns: GROUP BY labels, total, announcements; the
        // final withdrawals value is the vector sample. Project that joined
        // row back to the original single-aggregate SQL schema.
        let group_count = joined_labels.labels.len().checked_sub(2)?;
        if group_count == 0 {
            return None;
        }
        let QueryResult::Vector(joined) = joined_result else {
            return None;
        };
        let mut projected = Vec::with_capacity(joined.values.len());
        for element in joined.values {
            let total = element
                .labels
                .labels
                .get(group_count)?
                .parse::<f64>()
                .ok()?;
            projected.push(InstantVectorElement::new(
                KeyByLabelValues::new_with_labels(element.labels.labels[..group_count].to_vec()),
                total,
            ));
        }
        let output_labels = KeyByLabelNames::new(joined_labels.labels[..group_count].to_vec());
        info!(
            serving_path = "partition-reused-exact-count-topk",
            candidate_count = projected.len(),
            requested_limit = topk.k,
            "re-scored COUNT top-k candidates from exact A/W sibling state"
        );
        Some((
            output_labels,
            QueryResult::vector(projected, joined.timestamp),
        ))
    }

    fn execute_sql_serving_plan(
        &self,
        plan: &SqlServingPlan,
        raw_query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        debug!(input_count = plan.inputs.len(), residual = ?plan.residual, "executing SQL serving plan");
        debug!(
            serving_path = "sql-plan-dispatch",
            residual = ?plan.residual,
            input_count = plan.inputs.len(),
            "BGPiggy SQL serving diagnostic"
        );
        match plan.residual {
            SqlResidualOp::Identity | SqlResidualOp::SortLimitFilter => {
                self.execute_generic_sql_summary_plan(plan, time)
            }
            SqlResidualOp::BucketedCountIf => self.handle_bucketed_countif_sql(raw_query, time),
            SqlResidualOp::TopNPerBucket => {
                self.handle_bucketed_topn_sql(&plan.rewritten_query, time)
            }
            SqlResidualOp::OriginSetCardinality => {
                self.handle_moas_sql(&plan.rewritten_query, time)
            }
            SqlResidualOp::DistinctProject => {
                self.handle_select_distinct_sql(&plan.rewritten_query, time)
            }
            SqlResidualOp::ArgExtremum => self.handle_arg_agg_sql(&plan.rewritten_query, time),
            SqlResidualOp::Divide => {
                if self.is_avg_sql(&plan.rewritten_query, time) {
                    self.handle_avg_sql(
                        &plan.rewritten_query,
                        plan.computed_group_by_alias.as_deref(),
                        time,
                    )
                } else {
                    self.handle_derived_ratio_sql(&plan.rewritten_query, time)
                }
            }
            SqlResidualOp::PredicateFilter => {
                self.handle_group_by_having_count_sql(&plan.rewritten_query, time)
            }
            SqlResidualOp::CountIfFilter => {
                self.handle_hidden_countif_having_sql(&plan.rewritten_query, time)
            }
            SqlResidualOp::RebucketHistogram => self
                .handle_two_stage_histogram_sql(&plan.rewritten_query, time)
                .or_else(|| self.handle_weekly_moas_histogram_sql(&plan.rewritten_query, time)),
            SqlResidualOp::SemiJoin => {
                self.handle_correlated_in_subquery_sql(&plan.rewritten_query, time)
            }
            SqlResidualOp::PercentOfTotal => {
                self.handle_grand_total_pct_sql(&plan.rewritten_query, time)
            }
            SqlResidualOp::CumulativeSum => {
                self.handle_running_total_sql(&plan.rewritten_query, time)
            }
            SqlResidualOp::ProjectJoin => self.handle_multi_aggregate_sql(
                &plan.rewritten_query,
                plan.computed_group_by_alias.as_deref(),
                time,
            ),
        }
    }

    fn lower_sql_serving_plan(&self, raw_query: &str, time: f64) -> SqlServingPlan {
        // This one must be detected on the raw query. Its time bucket expression
        // is destroyed by the computed-GROUP-BY rewrite.
        if self.is_bucketed_countif_sql(raw_query, time) {
            return SqlServingPlan {
                inputs: Vec::new(),
                residual: SqlResidualOp::BucketedCountIf,
                rewritten_query: raw_query.to_string(),
                computed_group_by_alias: None,
            };
        }

        // Percentage-of-total has two aggregate-looking SELECT expressions,
        // but the second is a residual computed from the first.  Recognize it
        // before the generic multi-aggregate handler so the existing
        // single-state percentage implementation owns the query.
        if parse_grand_total_pct_query(raw_query).is_some() {
            return SqlServingPlan {
                inputs: self.sql_plan_inputs(raw_query, &SqlResidualOp::PercentOfTotal),
                residual: SqlResidualOp::PercentOfTotal,
                rewritten_query: raw_query.to_string(),
                computed_group_by_alias: None,
            };
        }

        // A derived ratio can expose its numerator and denominator as
        // separate aggregate columns, so it also satisfies the broader
        // multi-aggregate detector below. Preserve the division as a
        // serve-time residual by recognizing this more specific shape first.
        // In particular, W5 q506 combines count(*) and uniqExact(prefix)
        // while grouping by an ingest-materialized origin-AS alias.
        if let Some(ratio) = parse_derived_ratio_query(raw_query) {
            return SqlServingPlan {
                inputs: self.sql_plan_inputs(raw_query, &SqlResidualOp::Divide),
                residual: SqlResidualOp::Divide,
                rewritten_query: raw_query.to_string(),
                computed_group_by_alias: ratio
                    .computed_group_by
                    .as_ref()
                    .map(|(alias, ..)| alias.clone()),
            };
        }

        // Multi-aggregate queries must be classified before scalar derivation
        // rewrites.  Rewriting the whole SELECT first lets a raw-column
        // MIN/MAX/uniqExact arm consume the query and destroys its sibling
        // aggregates, aliases, HAVING clause, and join schema.  The
        // ProjectJoin handler deliberately rewrites and executes each arm
        // independently, which is the only semantics-preserving boundary.
        if parse_multi_aggregate_query(raw_query).is_some() {
            return SqlServingPlan {
                inputs: self.sql_plan_inputs(raw_query, &SqlResidualOp::ProjectJoin),
                residual: SqlResidualOp::ProjectJoin,
                rewritten_query: raw_query.to_string(),
                computed_group_by_alias: parse_computed_group_by_query(raw_query).map(|m| m.alias),
            };
        }

        let computed_group_by_alias = parse_computed_group_by_query(raw_query).map(|m| m.alias);
        let rewritten_query = self.rewrite_recognized_pattern_fixpoint(raw_query);
        let residual = self.classify_sql_residual_op(&rewritten_query, time);
        let inputs = self.sql_plan_inputs(&rewritten_query, &residual);

        SqlServingPlan {
            inputs,
            residual,
            rewritten_query,
            computed_group_by_alias,
        }
    }

    fn classify_sql_residual_op(&self, query: &str, time: f64) -> SqlResidualOp {
        if looks_like_moas_sql(query) {
            return SqlResidualOp::OriginSetCardinality;
        }
        if parse_select_distinct_query(query).is_some() {
            return SqlResidualOp::DistinctProject;
        }
        if parse_arg_agg_query(query).is_some() {
            return SqlResidualOp::ArgExtremum;
        }
        if self.is_avg_sql(query, time) {
            return SqlResidualOp::Divide;
        }
        if parse_group_by_having_count_query(query).is_some() {
            return SqlResidualOp::PredicateFilter;
        }
        if parse_hidden_countif_having_query(query).is_some() {
            return SqlResidualOp::CountIfFilter;
        }
        if parse_two_stage_histogram_query(query).is_some()
            || parse_weekly_moas_histogram_query(query).is_some()
        {
            return SqlResidualOp::RebucketHistogram;
        }
        if parse_correlated_in_subquery_query(query).is_some() {
            return SqlResidualOp::SemiJoin;
        }
        if parse_grand_total_pct_query(query).is_some() {
            return SqlResidualOp::PercentOfTotal;
        }
        if parse_running_total_query(query).is_some() {
            return SqlResidualOp::CumulativeSum;
        }
        if parse_bucketed_topn_query(query).is_some() {
            return SqlResidualOp::TopNPerBucket;
        }
        if parse_derived_ratio_query(query).is_some() {
            return SqlResidualOp::Divide;
        }
        if parse_multi_aggregate_query(query).is_some() {
            return SqlResidualOp::ProjectJoin;
        }
        // The generic execution kernel owns ORDER BY/LIMIT/HAVING post-processing.
        // We record that residual explicitly when it exists; otherwise this is
        // a pure summary lookup.
        if self.has_sql_post_processing(query, time) {
            SqlResidualOp::SortLimitFilter
        } else {
            SqlResidualOp::Identity
        }
    }

    fn sql_plan_inputs(&self, query: &str, residual: &SqlResidualOp) -> Vec<SqlPlanInput> {
        match residual {
            SqlResidualOp::Divide => parse_derived_ratio_query(query)
                .map(|m| {
                    build_derived_ratio_surrogates(&m)
                        .into_iter()
                        .map(|query| SqlPlanInput::Summary { query })
                        .collect()
                })
                .unwrap_or_else(|| {
                    vec![SqlPlanInput::Summary {
                        query: query.to_string(),
                    }]
                }),
            SqlResidualOp::ProjectJoin => parse_multi_aggregate_query(query)
                .map(|m| {
                    build_multi_aggregate_surrogates(&m)
                        .into_iter()
                        .map(|query| SqlPlanInput::Summary { query })
                        .collect()
                })
                .unwrap_or_else(|| {
                    vec![SqlPlanInput::Summary {
                        query: query.to_string(),
                    }]
                }),
            SqlResidualOp::PercentOfTotal => parse_grand_total_pct_query(query)
                .map(|m| {
                    vec![SqlPlanInput::Summary {
                        query: build_grand_total_pct_surrogate(&m),
                    }]
                })
                .unwrap_or_else(|| {
                    vec![SqlPlanInput::Summary {
                        query: query.to_string(),
                    }]
                }),
            SqlResidualOp::CumulativeSum => parse_running_total_query(query)
                .map(|m| {
                    vec![SqlPlanInput::Summary {
                        query: build_running_total_surrogate(&m),
                    }]
                })
                .unwrap_or_else(|| {
                    vec![SqlPlanInput::Summary {
                        query: query.to_string(),
                    }]
                }),
            SqlResidualOp::RebucketHistogram => parse_two_stage_histogram_query(query)
                .map(|m| {
                    vec![SqlPlanInput::Summary {
                        query: build_two_stage_histogram_inner_surrogate(&m),
                    }]
                })
                .or_else(|| {
                    parse_weekly_moas_histogram_query(query).map(|m| {
                        vec![SqlPlanInput::Summary {
                            query: build_weekly_moas_histogram_inner_surrogate(&m),
                        }]
                    })
                })
                .unwrap_or_else(|| {
                    vec![SqlPlanInput::Summary {
                        query: query.to_string(),
                    }]
                }),
            SqlResidualOp::PredicateFilter => parse_group_by_having_count_query(query)
                .map(|m| {
                    vec![SqlPlanInput::Summary {
                        query: build_group_by_having_count_surrogate(&m),
                    }]
                })
                .unwrap_or_else(|| {
                    vec![SqlPlanInput::Summary {
                        query: query.to_string(),
                    }]
                }),
            _ => vec![SqlPlanInput::Summary {
                query: query.to_string(),
            }],
        }
    }

    fn has_sql_post_processing(&self, query: &str, time: f64) -> bool {
        let schema = match &self.inference_config.read().unwrap().schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            SchemaConfig::ElasticSQL(sql_schema) => sql_schema.clone(),
            _ => return false,
        };
        let Ok(statements) = parser::parse_sql(&GenericDialect {}, query) else {
            return false;
        };
        let Some(data) = SQLPatternParser::new(&schema, time).parse_query(&statements) else {
            return false;
        };
        let post = SqlPostProcessing::from_query_data(&data);
        !post.is_noop()
    }

    fn execute_generic_sql_summary_plan(
        &self,
        plan: &SqlServingPlan,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let (context, post) = self.build_query_execution_context_sql_with_post_processing(
            plan.rewritten_query.clone(),
            plan.computed_group_by_alias.as_deref(),
            time,
        )?;
        let is_topk = context.metadata.statistic_to_compute == Statistic::Topk;
        // Exact top-k uses a MultipleSum map followed by SQL ORDER BY/LIMIT.
        // Run it through the borrowed path as well: that path applies lifted
        // resource predicates (for example a peer_asn grouped into a shared
        // state) before ranking.  The generic top-k executor otherwise merges
        // every outer group and can return another resource's heavy hitters.
        // Sketch-backed top-k is unaffected because its accumulator is not
        // MultipleSum and therefore declines this fast path.
        if let Some(result) = self.execute_borrowed_multiple_sum(&context, &post) {
            return Some(result);
        }
        if !is_topk {
            if let Some(result) = self.execute_borrowed_cardinality_topk(&context, &post) {
                return result;
            }
        }
        // Top-k: enable heap-based limiting (truncate to k) but NOT PromQL-style
        // metric-name formatting; the sketch heap already produces the ranked
        // `(group-by key, count)` rows, so SQL ORDER BY / LIMIT post-processing
        // would be redundant and is skipped.
        let (output_labels, result) = self.execute_context(context, is_topk, false)?;
        let result = if is_topk {
            result
        } else {
            post.apply(&output_labels, result)
        };
        Some((output_labels, result))
    }

    /// Prefer the scalar MultipleSum visitor, including its resource-aware
    /// filtered form, and preserve the generic executor as the compatibility
    /// fallback for other accumulator types and residual shapes.
    fn execute_context_prefer_borrowed_multiple_sum(
        &self,
        context: QueryExecutionContext,
        post: &SqlPostProcessing,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        if let Some(result) = self.execute_borrowed_multiple_sum(&context, post) {
            return Some(result);
        }
        let (output_labels, result) = self.execute_context(context, false, false)?;
        let result = post.apply(&output_labels, result);
        Some((output_labels, result))
    }

    /// Stream a grouped MultipleSum result directly from the store. The
    /// ordinary pipeline clones every pane accumulator, merges those clones,
    /// and then materializes the same per-key scalars. Dashboard queries such
    /// as q026/q063 execute several count/countIf branches over large prefix
    /// maps, so those deep copies dominate their latency. The store already
    /// provides a multi-pane scalar reducer; consume it here and clone each
    /// final key only once.
    fn execute_borrowed_multiple_sum(
        &self,
        context: &QueryExecutionContext,
        post: &SqlPostProcessing,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        if context.agg_info.aggregation_type_for_value != AggregationType::MultipleSum
            || context.store_plan.keys_query.is_some()
            || context.metadata.query_output_labels.is_empty()
        {
            return None;
        }
        if !literal_constraints_for_labels(&context.spatial_filter, &context.aggregated_labels)
            .is_empty()
        {
            return None;
        }
        let outer_constraints =
            lifted_outer_group_constraints(&context.spatial_filter, &context.grouping_labels);

        let params = &context.store_plan.values_query;
        if context
            .store_plan
            .values_temporal_cover
            .as_ref()
            .is_some_and(|cover| {
                cover
                    .iter()
                    .any(|segment| segment.aggregation_id != params.aggregation_id)
            })
        {
            return None;
        }

        let mut values = Vec::new();
        let mut visitor = |key: &KeyByLabelValues, value: f64| {
            values.push(InstantVectorElement::new(key.clone(), value));
            true
        };
        let visited = if outer_constraints.is_empty() {
            self.store.visit_multiple_sum_groups(
                &params.metric,
                params.aggregation_id,
                params.start_timestamp,
                params.end_timestamp,
                &mut visitor,
            )
        } else {
            let mut outer_predicate = |key: &Option<KeyByLabelValues>| {
                outer_group_matches_constraints(key, &outer_constraints)
            };
            self.store.visit_multiple_sum_groups_filtered(
                &params.metric,
                params.aggregation_id,
                params.start_timestamp,
                params.end_timestamp,
                &mut outer_predicate,
                &mut visitor,
            )
        };
        let stats = match visited {
            Ok(Some(stats)) => stats,
            Ok(None) => return None,
            Err(error) => {
                debug!("borrowed MultipleSum path unavailable: {error}");
                return None;
            }
        };

        let output_labels = context.metadata.query_output_labels.clone();
        let materialized_rows = values.len();
        let result = post.apply(
            &output_labels,
            QueryResult::vector(values, context.query_time),
        );
        debug!(
            serving_path = if outer_constraints.is_empty() {
                "borrowed-multiple-sum"
            } else {
                "borrowed-filtered-multiple-sum"
            },
            outer_constraints = outer_constraints.len(),
            panes_read = stats.panes_read,
            groups_visited = stats.groups_visited,
            rows_materialized = materialized_rows,
            group_keys_cloned = stats.group_keys_cloned,
            boxed_accumulator_clones = stats.boxed_accumulator_clones,
            "borrowed multi-pane MultipleSum serving fast path"
        );
        Some((output_labels, result))
    }

    /// Fast path for exact grouped cardinality over one physical pane followed
    /// by independently evaluable HAVING/ORDER BY/LIMIT. The store invokes the
    /// visitor with borrowed Arc-backed accumulators and interned keys, so the
    /// exact sets and rejected group keys are never cloned.
    fn execute_borrowed_cardinality_topk(
        &self,
        context: &QueryExecutionContext,
        post: &SqlPostProcessing,
    ) -> Option<Option<(KeyByLabelNames, QueryResult)>> {
        if context.metadata.statistic_to_compute != Statistic::Cardinality
            || context.agg_info.aggregation_type_for_value != AggregationType::SetAggregator
            || context.store_plan.keys_query.is_some()
        {
            return None;
        }
        let has_lifted_outer_constraint =
            !lifted_outer_group_constraints(&context.spatial_filter, &context.grouping_labels)
                .is_empty();
        let limit = post.limit.and_then(|n| usize::try_from(n).ok())?;
        if limit == 0 {
            return Some(Some((
                context.metadata.query_output_labels.clone(),
                QueryResult::vector(Vec::new(), context.query_time),
            )));
        }
        let order = Arc::new(CardinalityRowOrder {
            aggregation_alias: post.aggregation_alias.clone(),
            output_labels: context.metadata.query_output_labels.labels.clone(),
            order_by: post.order_by.clone(),
        });
        if !order.is_resolvable() {
            return None;
        }

        let mut collector = BoundedCardinalityCollector::new(limit, Arc::clone(&order));
        let mut projection_failed = false;
        let query_kwargs = &context.metadata.query_kwargs;
        let having = post.having.clone();
        let mut visitor = |key: &Option<KeyByLabelValues>,
                           accumulator: &dyn crate::AggregateCore| {
            if projection_failed {
                return;
            }
            if accumulator.get_accumulator_type() != AggregationType::SetAggregator {
                projection_failed = true;
                return;
            }
            let Ok(value) =
                accumulator.query_statistic(Statistic::Cardinality, &None, query_kwargs)
            else {
                projection_failed = true;
                return;
            };
            let Some(key) = key.as_ref() else {
                projection_failed = true;
                return;
            };
            collector.consider_after_having(key, value, having.as_ref());
        };

        let params = &context.store_plan.values_query;
        let visit = if has_lifted_outer_constraint {
            None
        } else {
            match self.store.visit_single_pane(
                &params.metric,
                params.aggregation_id,
                params.start_timestamp,
                params.end_timestamp,
                &mut visitor,
            ) {
                Ok(Some(stats)) if !projection_failed => Some(stats),
                Ok(_) => None,
                Err(e) => {
                    debug!("Borrowed cardinality fast path unavailable: {e}");
                    None
                }
            }
        };

        if visit.is_none() {
            // Multi-pane exact cardinality does not need to clone and merge
            // every SetAggregator. Union the Arc-backed members directly by
            // group, then feed only the final cardinalities into the bounded
            // HAVING/top-k collector. This also understands a hierarchical
            // temporal cover whose panes come from different aggregation IDs.
            // Keep every timestamped map alive until the union is consumed so
            // both group keys and exact-set members can be borrowed directly
            // from the Arc-backed accumulators.  The previous implementation
            // cloned every distinct origin for every prefix into a second
            // HashSet before retaining only LIMIT rows.  q022 has a very
            // large prefix population and tiny per-prefix sets, so those
            // clones dominated its exact serving latency and workspace.
            let mut segments = Vec::new();
            let mut compatible = true;
            let mut panes_read = 0usize;
            let mut groups_visited = 0usize;

            if let Some(cover) = &context.store_plan.values_temporal_cover {
                for segment in cover {
                    let scoped = StoreQueryParams {
                        metric: params.metric.clone(),
                        aggregation_id: segment.aggregation_id,
                        start_timestamp: segment.start_ms,
                        end_timestamp: segment.end_ms,
                        is_exact_query: false,
                    };
                    let Ok(timestamped) = self.execute_store_query_for_outer_groups(
                        &scoped,
                        &context.spatial_filter,
                        &context.grouping_labels,
                    ) else {
                        return None;
                    };
                    segments.push(timestamped);
                }
            } else {
                let Ok(timestamped) = self.execute_store_query_for_outer_groups(
                    params,
                    &context.spatial_filter,
                    &context.grouping_labels,
                ) else {
                    return None;
                };
                segments.push(timestamped);
            }

            if segments.len() == 1 {
                // A hierarchy normally answers q022 from one selected level.
                // Union one prefix at a time and discard its temporary member
                // index immediately. The previous all-groups map retained a
                // HashSet entry for every (prefix, origin) pair until the end
                // of the query even though only LIMIT cardinalities survive.
                for (group, panes) in &segments[0] {
                    let Some(group) = group.as_ref() else {
                        compatible = false;
                        continue;
                    };
                    let mut members = SmallExactMemberSet::new();
                    for (_window, precompute) in panes {
                        panes_read += 1;
                        groups_visited += 1;
                        let Some(set) = precompute
                            .as_any()
                            .downcast_ref::<SetAggregatorAccumulator>()
                        else {
                            compatible = false;
                            continue;
                        };
                        for member in set.member_strings() {
                            members.insert(member);
                        }
                    }
                    collector.consider_after_having(group, members.len() as f64, having.as_ref());
                }
            } else {
                // A boundary-spanning cover can draw from several temporal
                // levels. Preserve one borrowed union per group in that less
                // common case so a member present in two levels is counted
                // once without copying its payload.
                let mut members_by_group: HashMap<&KeyByLabelValues, HashSet<&str>> =
                    HashMap::new();
                for timestamped in &segments {
                    for (group, panes) in timestamped {
                        let Some(group) = group.as_ref() else {
                            compatible = false;
                            continue;
                        };
                        let union = members_by_group.entry(group).or_default();
                        for (_window, precompute) in panes {
                            panes_read += 1;
                            groups_visited += 1;
                            let Some(set) = precompute
                                .as_any()
                                .downcast_ref::<SetAggregatorAccumulator>()
                            else {
                                compatible = false;
                                continue;
                            };
                            union.extend(set.member_strings().filter(|value| !value.is_empty()));
                        }
                    }
                }
                for (group, members) in members_by_group {
                    collector.consider_after_having(group, members.len() as f64, having.as_ref());
                }
            }

            if !compatible {
                return None;
            }

            let (values, key_clones) = collector.finish();
            let materialized_rows = values.len();
            info!(
                serving_path = "streaming-exact-cardinality",
                panes_read,
                groups_visited,
                materialized_rows,
                maximum_heap_size = materialized_rows,
                group_keys_cloned = key_clones,
                exact_set_deep_clones = 0,
                "streaming multi-pane exact-cardinality top-k fast path"
            );
            return Some(Some((
                context.metadata.query_output_labels.clone(),
                QueryResult::vector(values, context.query_time),
            )));
        }

        let (values, key_clones) = collector.finish();
        let materialized_rows = values.len();
        #[cfg(test)]
        {
            LAST_CARDINALITY_KEY_CLONES.store(key_clones as u64, AtomicOrdering::Relaxed);
            LAST_CARDINALITY_HEAP_MAX.store(materialized_rows as u64, AtomicOrdering::Relaxed);
        }
        debug!(
            serving_path = "borrowed-exact-cardinality",
            groups_visited = visit.unwrap().groups_visited,
            materialized_rows,
            maximum_heap_size = materialized_rows,
            group_keys_cloned = key_clones,
            exact_set_deep_clones = 0,
            exact_set_bytes_copied = 0,
            "borrowed exact-cardinality top-k fast path"
        );
        Some(Some((
            context.metadata.query_output_labels.clone(),
            QueryResult::vector(values, context.query_time),
        )))
    }

    fn is_bucketed_countif_sql(&self, query: &str, time: f64) -> bool {
        let schema = match &self.inference_config.read().unwrap().schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            SchemaConfig::ElasticSQL(sql_schema) => sql_schema.clone(),
            _ => return false,
        };
        let Ok(statements) = parser::parse_sql(&GenericDialect {}, query) else {
            return false;
        };
        let Some(bucketed) =
            SQLPatternParser::new(&schema, time).parse_bucketed_countif_query(&statements)
        else {
            return false;
        };

        // A single bucketed uniqExact(col), such as q012's
        // `toDate(timestamp) AS day, uniqExact(prefix) ... GROUP BY day`, is
        // better served by the generic grouped-cardinality path: the planner
        // registers it as one `SetAggregator` grouped by the computed bucket
        // label, and the generic executor returns one row per bucket. The
        // bucketed-countIf handler is for count/countIf time-series outputs
        // and otherwise steals this shape before the derived-value rewrite can
        // bind it to the maintained state.
        !(bucketed.outputs.len() == 1 && bucketed.outputs[0].cardinality_column.is_some())
    }

    fn is_avg_sql(&self, query: &str, time: f64) -> bool {
        let schema = match &self.inference_config.read().unwrap().schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            SchemaConfig::ElasticSQL(sql_schema) => sql_schema.clone(),
            _ => return false,
        };
        let Ok(statements) = parser::parse_sql(&GenericDialect {}, query) else {
            return false;
        };
        let Some(data) = SQLPatternParser::new(&schema, time).parse_query(&statements) else {
            return false;
        };
        data.aggregation_info.get_name().eq_ignore_ascii_case("avg")
    }

    /// Tries each recognized complex-SQL-shape rewrite in turn (lag-
    /// transition, token-select, token-explode, raw/computed-value
    /// aggregate) and returns the first one that fires, or the original
    /// query unchanged if none do. These are the same detectors
    /// asap-planner-rs uses to decide what to build - shared via
    /// sql_utilities::ast_matching::pattern_rewrites so the two can never
    /// silently disagree about what a given raw query means. An instance
    /// method (not the free function it once was) because the
    /// raw/computed-value-aggregate rewrite needs the live schema to check
    /// whether a column is already a real value column - a check the
    /// planner's own copy of this logic also makes.
    pub(crate) fn rewrite_recognized_pattern(&self, sql: &str) -> String {
        // MOAS has its own detection + surrogate-building (parse_moas_query /
        // handle_moas_sql) that must run on the *raw* query text. The
        // tokenized MOAS shape also satisfies looks_like_token_select_sql
        // (both tokenize as_path and index [-1]), so without this early
        // return the token-select rewrite below would mangle a MOAS query
        // into a broken surrogate before MOAS ever saw the original text -
        // and every caller of this function (not just handle_query_sql)
        // needs that guarantee, since this is the single shared rewrite
        // entry point.
        if looks_like_moas_sql(sql) {
            return sql.to_string();
        }
        if let Some(rewritten) = rewrite_lag_transition_query(sql) {
            warn!("lag-transition rewrite produced SQL: {}", rewritten);
            return rewritten;
        }
        if let Some(rewritten) = rewrite_lag_gap_query(sql) {
            warn!("lag-gap rewrite produced SQL: {}", rewritten);
            return rewritten;
        }
        if let Some(rewritten) = rewrite_token_select_query(sql) {
            warn!("token-select rewrite produced SQL: {}", rewritten);
            return rewritten;
        }
        if let Some(rewritten) = rewrite_token_explode_query(sql) {
            warn!("token-explode rewrite produced SQL: {}", rewritten);
            return rewritten;
        }
        if let Some(rewritten) = rewrite_flat_token_explode_query(sql) {
            warn!("flat token-explode rewrite produced SQL: {}", rewritten);
            return rewritten;
        }
        if let Some(rewritten) = rewrite_arrayzip_edge_explode_query(sql) {
            warn!("arrayZip edge-explode rewrite produced SQL: {}", rewritten);
            return rewritten;
        }
        if let Some(rewritten) = rewrite_computed_group_by_query(sql) {
            warn!("computed-GROUP-BY rewrite produced SQL: {}", rewritten);
            return rewritten;
        }
        // MIN/MAX/SUM/AVG/uniqExact over a raw (non-value) column, or a
        // computed expression / trivial toString wrapper around one - see
        // rewrite_raw_value_agg_query's doc comment. Needs the live schema,
        // unlike every rewrite above.
        {
            let schema = match &self.inference_config.read().unwrap().schema {
                SchemaConfig::SQL(sql_schema) => Some(sql_schema.clone()),
                SchemaConfig::ElasticSQL(sql_schema) => Some(sql_schema.clone()),
                _ => None,
            };
            if let Some(schema) = schema {
                if let Some(rewritten) = rewrite_raw_value_agg_query(sql, &schema) {
                    warn!(
                        "raw/computed-value-aggregate rewrite produced SQL: {}",
                        rewritten
                    );
                    return rewritten;
                }
                if let Some(rewritten) = rewrite_arg_agg_query(sql, &schema) {
                    warn!("arg-aggregate rewrite produced SQL: {}", rewritten);
                    return rewritten;
                }
            }
        }
        sql.to_string()
    }

    /// Applies SQL shape rewrites until no additional rewrite fires. Some
    /// supported shapes are intentionally compositional: for example,
    /// `toDate(timestamp) AS day, uniqExact(prefix)` first lowers the computed
    /// GROUP BY expression to the stored `day` label, then lowers the raw
    /// metadata-column aggregate onto its derived-value table. A single pass
    /// stops after the first transformation and leaves serving unable to find
    /// the maintained state registered by the planner. Keep the cap small to
    /// prevent accidental rewrite cycles from looping forever.
    fn rewrite_recognized_pattern_fixpoint(&self, sql: &str) -> String {
        let mut current = sql.to_string();
        for _ in 0..4 {
            let next = self.rewrite_recognized_pattern(&current);
            if next == current {
                break;
            }
            current = next;
        }
        current
    }

    /// Public entry point retained for tests that only need the execution
    /// context (e.g. assertions on `agg_info` or `metadata`). Discards the
    /// SQL post-processing side-channel since it isn't applied without a
    /// `QueryResult` to operate on.
    pub fn build_query_execution_context_sql(
        &self,
        query: String,
        time: f64,
    ) -> Option<QueryExecutionContext> {
        self.build_query_execution_context_sql_with_post_processing(query, None, time)
            .map(|(ctx, _)| ctx)
    }

    fn find_query_config_sql_moas(&self) -> Option<QueryConfig> {
        let ic = self.inference_config.read().unwrap();

        ic.query_configs
            .iter()
            .find(|config| looks_like_moas_registered_sql(&config.query))
            .cloned()
    }

    fn handle_moas_sql(&self, query: &str, time: f64) -> Option<(KeyByLabelNames, QueryResult)> {
        if !looks_like_moas_sql(query) {
            return None;
        }

        warn!("MOAS handler matched query");

        let schema = match &self.inference_config.read().unwrap().schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            SchemaConfig::PromQL(_) => {
                warn!("MOAS handler: non-SQL schema");
                return None;
            }
            &SchemaConfig::ElasticQueryDSL(_) => {
                warn!("MOAS handler: ElasticQueryDSL schema");
                return None;
            }
            SchemaConfig::ElasticSQL(sql_schema) => sql_schema.clone(),
        };

        let m = match parse_moas_query(query) {
            Some(m) => m,
            None => {
                warn!("MOAS handler: could not parse MOAS query");
                return None;
            }
        };
        let surrogate = build_moas_surrogate(&m);
        warn!("MOAS surrogate query: {}", surrogate);

        let statements = match parser::parse_sql(&GenericDialect {}, surrogate.as_str()) {
            Ok(statements) => statements,
            Err(e) => {
                warn!("MOAS handler: could not parse surrogate query: {}", e);
                return None;
            }
        };

        let query_data = match SQLPatternParser::new(&schema, time).parse_query(&statements) {
            Some(qd) => qd,
            None => {
                warn!("MOAS handler: SQLPatternParser rejected surrogate query");
                return None;
            }
        };
        let requested_group = query_data
            .spatial_filter
            .as_deref()
            .and_then(|filter| literal_filter_value(filter, &m.group_by));

        let query_config = match self.find_query_config_sql_moas() {
            Some(config) => config,
            None => {
                warn!("MOAS handler: no MOAS query_config found");
                return None;
            }
        };

        let aggregation_id = match query_config.aggregations.first() {
            Some(agg) => agg.aggregation_id,
            None => {
                warn!("MOAS handler: query_config has no aggregations");
                return None;
            }
        };
        warn!(
            "MOAS handler: using aggregation_id={} metric={} duration_s={}",
            aggregation_id,
            query_data.metric,
            query_data.time_info.get_duration()
        );

        let end_timestamp = self.align_end_timestamp_sql(Self::convert_query_time_to_data_time(
            query_data.time_info.get_start() + query_data.time_info.get_duration(),
        ));
        let duration_ms = (query_data.time_info.get_duration() * 1000.0).round() as u64;
        let start_timestamp = match end_timestamp.checked_sub(duration_ms) {
            Some(ts) => ts,
            None => {
                warn!("MOAS handler: invalid start/end timestamps");
                return None;
            }
        };

        let params = StoreQueryParams {
            metric: query_data.metric.clone(),
            aggregation_id,
            start_timestamp,
            end_timestamp,
            is_exact_query: false,
        };
        let timestamped_map = match self.execute_store_query(&params) {
            Ok(map) => map,
            Err(e) => {
                warn!("MOAS handler: store query failed: {}", e);
                return None;
            }
        };

        warn!(
            "MOAS handler: store returned {} {} groups",
            timestamped_map.len(),
            m.group_by
        );

        let mut rows: Vec<(String, Vec<String>)> = Vec::new();

        for (group_key, timestamped_buckets) in timestamped_map {
            let Some(group_key_values) = group_key else {
                continue;
            };

            let group_value = group_key_values
                .get(0)
                .map(|s| s.to_string())
                .unwrap_or_default();
            if group_value.is_empty() {
                continue;
            }
            if requested_group
                .as_ref()
                .is_some_and(|expected| &group_value != expected)
            {
                continue;
            }

            let mut origins: HashSet<String> = HashSet::new();

            for (_bucket, precompute) in timestamped_buckets {
                if let Some(keys) = precompute.get_keys() {
                    for key in keys {
                        if let Some(origin) = key.get(0) {
                            if !origin.is_empty() {
                                origins.insert(origin.to_string());
                            }
                        }
                    }
                }
            }

            if origins.len() > 1 {
                let mut origins_vec: Vec<String> = origins.into_iter().collect();
                origins_vec.sort();
                rows.push((group_value, origins_vec));
            }
        }

        warn!("MOAS handler: produced {} MOAS rows", rows.len());

        rows.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then_with(|| a.0.cmp(&b.0)));

        let values: Vec<InstantVectorElement> = rows
            .into_iter()
            .map(|(group_value, origins)| {
                let origin_count = origins.len() as f64;
                let origins_joined = origins.join(",");
                InstantVectorElement::new(
                    KeyByLabelValues::new_with_labels(vec![group_value, origins_joined]),
                    origin_count,
                )
            })
            .collect();

        let output_labels = KeyByLabelNames::new(vec![m.group_by.clone(), "origins".to_string()]);

        Some((output_labels, QueryResult::vector(values, end_timestamp)))
    }

    /// `SELECT DISTINCT <col> FROM ... WHERE ...`, no GROUP BY - see
    /// `SelectDistinctMatch` / `get_select_distinct_streaming_aggregation_configs`
    /// on the planner side. The registered precompute is a `SetAggregator`
    /// with an empty grouping key tracking `col`'s exact distinct values (the
    /// same swap MOAS makes for `COUNT(DISTINCT label)` under a GROUP BY,
    /// just with no outer group), so this reads back every distinct value
    /// across the whole time window - one output row per value, no numeric
    /// aggregate at all.
    fn handle_select_distinct_sql(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let m = parse_select_distinct_query(query)?;

        warn!("SELECT DISTINCT handler matched query");

        let schema = match &self.inference_config.read().unwrap().schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            SchemaConfig::PromQL(_) => {
                warn!("SELECT DISTINCT handler: non-SQL schema");
                return None;
            }
            &SchemaConfig::ElasticQueryDSL(_) => {
                warn!("SELECT DISTINCT handler: ElasticQueryDSL schema");
                return None;
            }
            SchemaConfig::ElasticSQL(sql_schema) => sql_schema.clone(),
        };

        let surrogate = build_select_distinct_surrogate(&m);

        let statements = match parser::parse_sql(&GenericDialect {}, surrogate.as_str()) {
            Ok(statements) => statements,
            Err(e) => {
                warn!(
                    "SELECT DISTINCT handler: could not parse surrogate query: {}",
                    e
                );
                return None;
            }
        };

        let query_data = match SQLPatternParser::new(&schema, time).parse_query(&statements) {
            Some(qd) => qd,
            None => {
                warn!("SELECT DISTINCT handler: SQLPatternParser rejected surrogate query");
                return None;
            }
        };

        // The ordinary structural matcher, not a dedicated lookup like
        // MOAS's find_query_config_sql_moas - the surrogate is exactly the
        // classic single-aggregate CARDINALITY shape, and matches_sql_pattern
        // now compares spatial_filter too, so this correctly finds *this*
        // query's own registered config rather than colliding with another
        // SELECT DISTINCT query over a different filter.
        let query_config = match self.find_query_config_sql(&query_data) {
            Some(config) => config,
            None => {
                warn!("SELECT DISTINCT handler: no query_config found");
                return None;
            }
        };

        let aggregation_id = match query_config.aggregations.first() {
            Some(agg) => agg.aggregation_id,
            None => {
                warn!("SELECT DISTINCT handler: query_config has no aggregations");
                return None;
            }
        };
        let physical_grouping = self
            .streaming_config
            .read()
            .ok()?
            .get_aggregation_config(aggregation_id)?
            .grouping_labels
            .clone();
        let literal_constraints = literal_constraints_for_labels(
            query_data.spatial_filter.as_deref().unwrap_or_default(),
            &physical_grouping,
        );

        let end_timestamp = self.align_end_timestamp_sql(Self::convert_query_time_to_data_time(
            query_data.time_info.get_start() + query_data.time_info.get_duration(),
        ));
        let duration_ms = (query_data.time_info.get_duration() * 1000.0).round() as u64;
        let start_timestamp = match end_timestamp.checked_sub(duration_ms) {
            Some(ts) => ts,
            None => {
                warn!("SELECT DISTINCT handler: invalid start/end timestamps");
                return None;
            }
        };

        let params = StoreQueryParams {
            metric: query_data.metric.clone(),
            aggregation_id,
            start_timestamp,
            end_timestamp,
            is_exact_query: false,
        };

        let timestamped_map = match self.execute_store_query(&params) {
            Ok(map) => map,
            Err(e) => {
                warn!("SELECT DISTINCT handler: store query failed: {}", e);
                return None;
            }
        };

        let mut distinct_values: HashSet<String> = HashSet::new();
        // Empty grouping key -> one global group; unlike MOAS (which skips a
        // `None` group_key as "not a real prefix"), every group here is the
        // one we want, so both `None` and `Some(_)` are read.
        for (group_key, timestamped_buckets) in timestamped_map {
            if !literal_constraints.is_empty()
                && group_key
                    .as_ref()
                    .is_none_or(|key| !key_matches_literal_constraints(key, &literal_constraints))
            {
                continue;
            }
            for (_bucket, precompute) in timestamped_buckets {
                if let Some(keys) = precompute.get_keys() {
                    for key in keys {
                        if let Some(value) = key.get(0) {
                            if !value.is_empty() {
                                distinct_values.insert(value.to_string());
                            }
                        }
                    }
                }
            }
        }

        warn!(
            "SELECT DISTINCT handler: produced {} distinct values",
            distinct_values.len()
        );

        let mut values_vec: Vec<String> = distinct_values.into_iter().collect();
        values_vec.sort();

        let elements: Vec<InstantVectorElement> = values_vec
            .into_iter()
            .map(|v| InstantVectorElement::new(KeyByLabelValues::new_with_labels(vec![v]), 0.0))
            .collect();

        let output_labels = KeyByLabelNames::new(vec![m.column.clone()]);
        let (order_by, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
        let post = SqlPostProcessing {
            aggregation_alias: None,
            order_by,
            limit,
            having: None,
        };
        let result = post.apply(
            &output_labels,
            QueryResult::vector_without_value(elements, end_timestamp),
        );

        Some((output_labels, result))
    }

    /// `argMax(x, <time_column>)` / `argMin(x, <time_column>)` - see
    /// `ArgAggMatch`'s doc comment for the shape and
    /// `get_arg_agg_streaming_aggregation_configs`'s for the planner-side
    /// half. `MultipleArgAccumulator`'s real result is a string, which
    /// `AggregateCore::query_statistic` (numeric-only) can't return, so it
    /// gets its own dedicated handler rather than the classic
    /// `execute_context` path - the result is rendered as an extra LABEL
    /// column (via `query_statistic_string` + `vector_without_value`,
    /// exactly like `SELECT DISTINCT`'s own label-only result above),
    /// alongside the `GROUP BY` column, rather than a numeric `value`.
    fn handle_arg_agg_sql(&self, query: &str, time: f64) -> Option<(KeyByLabelNames, QueryResult)> {
        let limit_hint = parse_arg_agg_query(query)?
            .limit
            .as_deref()
            .and_then(|limit| limit.parse::<usize>().ok());
        let (m, values, end_timestamp) =
            self.try_execute_arg_agg_branch(query, time, limit_hint, false)?;

        let elements: Vec<InstantVectorElement> = values
            .into_iter()
            .map(|(mut labels, (_timestamp, arg_value))| {
                labels.push(arg_value);
                InstantVectorElement::new(KeyByLabelValues::new_with_labels(labels), 0.0)
            })
            .collect();

        let output_labels = KeyByLabelNames::new(vec![m.group_by_col.clone(), m.alias.clone()]);
        let limit = m.limit.as_ref().and_then(|s| s.parse::<u64>().ok());
        let post = SqlPostProcessing {
            aggregation_alias: None,
            order_by: Vec::new(),
            limit,
            having: None,
        };
        let result = post.apply(
            &output_labels,
            QueryResult::vector_without_value(elements, end_timestamp),
        );

        Some((output_labels, result))
    }

    /// Splits a query containing a standalone `avg(<expr>)` aggregate into
    /// two surrogates - one with `avg(<expr>)` replaced by `sum(<expr>)`,
    /// one with the SAME call replaced by `count(<expr>)`- otherwise
    /// textually identical (same GROUP BY / WHERE / everything else).
    /// Case-insensitive on the function name; returns `None` if no `avg(`
    /// is found or its parens don't balance.
    ///
    /// The count half is NOT `count(*)`: when `<expr>` is a raw/computed
    /// column (not already a real value column - the usual case, e.g.
    /// `length(splitByChar(...))`), `get_raw_value_agg_streaming_aggregation_configs`
    /// (planner side) registers BOTH of AVG's [Sum, Count] statistics on
    /// the SAME derived-value virtual table, via the SAME
    /// `build_agg_configs_for_statistics` call. `count(*)` never triggers
    /// that derived-table rewrite at query time (`rewrite_raw_value_agg_query`'s
    /// trigger list is `MIN/MAX/SUM/AVG/CARDINALITY/QUANTILE` - COUNT isn't
    /// in it, since counting real rows never needs the indirection), so it
    /// stays on the original base table and can never find that registration
    /// - `count(<expr>)` does trigger it, correctly landing on the same
    /// derived table AVG's own sum half uses.
    ///
    /// Since COUNT itself isn't in that trigger list either, `count(<expr>)`
    /// can't do this via the ordinary rewrite path in one step. Disguises it
    /// as `sum(<expr>)` (which DOES trigger the rewrite), runs the shared
    /// rewrite once to land on the correct derived table, then swaps the
    /// surviving `sum(` back to `count(` in the result - a query already
    /// naming a real value column on that derived table, which
    /// `rewrite_raw_value_agg_query` correctly no-ops on if run again
    /// (`schema.is_valid_value_column` already true), so this is safe to
    /// hand to the ordinary `build_query_execution_context_sql_with_post_processing`
    /// path afterward without any special handling there.
    fn split_avg_query(&self, query: &str) -> Option<(String, String)> {
        let lower = query.to_lowercase();
        let avg_idx = lower.find("avg(")?;
        let open_paren = avg_idx + "avg".len();
        let close_paren = find_matching_close_paren(query, open_paren)?;
        let before = &query[..avg_idx];
        let call_with_parens = &query[open_paren..=close_paren];
        let after = &query[close_paren + 1..];
        let sum_sql = format!("{before}sum{call_with_parens}{after}");

        let rewritten = self.rewrite_recognized_pattern(&sum_sql);
        let rewritten_lower = rewritten.to_lowercase();
        let sum_idx = rewritten_lower.find("sum(")?;
        let count_sql = format!(
            "{}count{}",
            &rewritten[..sum_idx],
            &rewritten[sum_idx + 3..]
        );

        Some((sum_sql, count_sql))
    }

    /// Computes a standalone `avg(<expr>)` aggregate by independently
    /// executing the equivalent `sum(<expr>)` and `count(*)` queries -
    /// each through the exact same machinery any ordinary single-aggregate
    /// query already uses - and dividing the two results per group key.
    ///
    /// There is no `Statistic::Avg`: `AggregationOperator::Avg` maps to
    /// `[Statistic::Sum, Statistic::Count]` (see its doc comment), and
    /// nowhere in the execution pipeline - `QueryExecutionContext`,
    /// `AggregationIdInfo`, `StoreQueryPlan` - is there a way to carry two
    /// aggregation ids for one query or a step that merges/divides two
    /// results; each of those types carries exactly one statistic end to
    /// end. Composing two complete, already-correct single-aggregate
    /// executions and dividing their outputs sidesteps teaching that whole
    /// pipeline a new dual-aggregation concept for what is, in the end,
    /// pure post-processing arithmetic - at the cost of computing the
    /// underlying sum and count as two separate store round-trips instead
    /// of one.
    ///
    /// Deliberately skips each sub-query's OWN `SqlPostProcessing`
    /// (ORDER BY / LIMIT/HAVING would be parsed off of `sum(...)`/`count(*)`
    /// text and target the wrong quantity) - callers apply the ORIGINAL
    /// query's post-processing to the divided result instead.
    fn try_execute_avg_branch(
        &self,
        query: &str,
        computed_group_by_alias: Option<&str>,
        time: f64,
    ) -> Option<(KeyByLabelNames, InstantVector)> {
        let (sum_sql, count_sql) = self.split_avg_query(query)?;

        let (sum_context, _sum_post) = self
            .build_query_execution_context_sql_with_post_processing(
                sum_sql,
                computed_group_by_alias,
                time,
            )?;
        let (sum_labels, sum_result) = self.execute_context(sum_context, false, false)?;
        let QueryResult::Vector(sum_vector) = sum_result else {
            warn!("avg handler: sum branch did not produce an instant vector");
            return None;
        };

        let (count_context, _count_post) = self
            .build_query_execution_context_sql_with_post_processing(
                count_sql,
                computed_group_by_alias,
                time,
            )?;
        let (_count_labels, count_result) = self.execute_context(count_context, false, false)?;
        let QueryResult::Vector(count_vector) = count_result else {
            warn!("avg handler: count branch did not produce an instant vector");
            return None;
        };

        let count_by_key: HashMap<Vec<String>, f64> = count_vector
            .values
            .into_iter()
            .map(|e| (e.labels.labels, e.value))
            .collect();

        let end_timestamp = sum_vector.timestamp;
        let values: Vec<InstantVectorElement> = sum_vector
            .values
            .into_iter()
            .filter_map(|e| {
                let count = *count_by_key.get(&e.labels.labels)?;
                if count == 0.0 {
                    return None;
                }
                Some(InstantVectorElement::new(e.labels, e.value / count))
            })
            .collect();

        Some((
            sum_labels,
            InstantVector {
                values,
                timestamp: end_timestamp,
                has_value: true,
            },
        ))
    }

    /// Standalone `avg(<expr>)` with no other aggregate in the same query
    /// (q013/q187's shape: a computed-GROUP-BY key plus one avg) - the
    /// `avg(x), count(*)` shape (q035/q091/q145) instead goes through
    /// `handle_multi_aggregate_sql`, which special-cases the avg branch the
    /// same way. Applies the query's OWN ORDER BY / LIMIT to the divided
    /// result, since `try_execute_avg_branch` deliberately skips post-
    /// processing on its two internal sub-queries.
    fn handle_avg_sql(
        &self,
        query: &str,
        computed_group_by_alias: Option<&str>,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        if !query.to_lowercase().contains("avg(") {
            return None;
        }
        // Multiple aggregates (avg alongside count/sum/etc.) belong to
        // handle_multi_aggregate_sql instead - only claim the truly
        // standalone shape here.
        if parse_multi_aggregate_query(query).is_some() {
            return None;
        }

        let (output_labels, vector) =
            self.try_execute_avg_branch(query, computed_group_by_alias, time)?;

        // `query` at this point has already been through rewrite_recognized_pattern,
        // so a computed-GROUP-BY alias (if any) is already bare - parse_computed_group_by_query
        // can no longer recognize the shape to hand back order_by_and_limit (same
        // reasoning as build_query_execution_context_sql_with_post_processing's
        // doc comment). ORDER BY / LIMIT always trail everything else in every
        // shape this handler claims, so just take the tail from whichever
        // keyword appears first.
        let lower = query.to_lowercase();
        let tail_start = ["order by", "limit"]
            .iter()
            .filter_map(|kw| lower.find(kw))
            .min();
        let order_by_and_limit = tail_start
            .map(|i| query[i..].trim_end_matches(';').trim())
            .unwrap_or("");
        let (order_by, limit) = parse_order_by_and_limit(order_by_and_limit);
        let post = SqlPostProcessing {
            aggregation_alias: None,
            order_by,
            limit,
            having: None,
        };
        let result = post.apply(&output_labels, QueryResult::Vector(vector));

        Some((output_labels, result))
    }

    /// Shared core of the ARGMAX/ARGMIN shape: parses `query` as an
    /// `ArgAggMatch`, reads and merges the underlying accumulator's state
    /// across every window the query range spans, and returns each group
    /// key's `query_statistic_string` result. Used both by the standalone
    /// single-aggregate handler above and by the multi-aggregate
    /// "all-labels" combiner below, which needs exactly this per-branch
    /// (group key -> arg-value string) mapping - not a fully rendered
    /// result - to build one combined row per key across several branches.
    fn try_execute_arg_agg_branch(
        &self,
        query: &str,
        time: f64,
        limit_hint: Option<usize>,
        ordered_group_key_limit: bool,
    ) -> Option<(ArgAggMatch, HashMap<Vec<String>, (f64, String)>, u64)> {
        let m = parse_arg_agg_query(query)?;

        let schema = match &self.inference_config.read().unwrap().schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            SchemaConfig::PromQL(_) => return None,
            &SchemaConfig::ElasticQueryDSL(_) => return None,
            SchemaConfig::ElasticSQL(sql_schema) => sql_schema.clone(),
        };

        let statements = parser::parse_sql(&GenericDialect {}, query).ok()?;
        let query_data = SQLPatternParser::new(&schema, time).parse_query(&statements)?;

        // Sanity check: the generic parser's `get_aggregation` accepts a
        // 2-argument aggregate call by silently keeping only the first
        // argument (see its own doc comment on the "other aggregations"
        // branch) - confirm what it actually saw really is ARGMAX/ARGMIN
        // before treating query_data as this handler's own shape.
        if !matches!(query_data.aggregation_info.get_name(), "ARGMAX" | "ARGMIN") {
            return None;
        }

        let requested_group = query_data
            .spatial_filter
            .as_deref()
            .and_then(|filter| literal_filter_value(filter, &m.group_by_col));
        let key_matches_requested = |key: &KeyByLabelValues| {
            requested_group
                .as_ref()
                .is_none_or(|expected| key.get(0) == Some(expected))
        };

        let query_config = self.find_query_config_sql(&query_data)?;

        let end_timestamp = self.align_end_timestamp_sql(Self::convert_query_time_to_data_time(
            query_data.time_info.get_start() + query_data.time_info.get_duration(),
        ));
        let duration_ms = (query_data.time_info.get_duration() * 1000.0).round() as u64;
        let start_timestamp = end_timestamp.checked_sub(duration_ms)?;

        // A planner-selected temporal hierarchy contains interchangeable
        // physical levels for one logical aggregate. The ARG fast path used
        // to read only `aggregations.first()`, which is incorrect for a range
        // ending inside a coarse pane: it can expose events later than the
        // requested end time. Build the same exact, non-overlapping cover as
        // the generic execution path so fine panes serve boundaries and
        // coarse panes serve the aligned interior.
        let temporal_cover = query_config
            .aggregations
            .iter()
            .filter_map(|reference| reference.temporal_group.as_deref())
            .find_map(|group| {
                let levels =
                    super::temporal_cover::levels_for_group(&query_config.aggregations, group);
                if levels.len() <= 1 {
                    return None;
                }
                match super::temporal_cover::exact_temporal_cover(
                    start_timestamp,
                    end_timestamp,
                    &levels,
                    32,
                ) {
                    Ok(cover) => Some(cover),
                    Err(error) => {
                        warn!(
                            temporal_group = group,
                            requested_start_ms = start_timestamp,
                            requested_end_ms = end_timestamp,
                            %error,
                            "arg-aggregate temporal cover planning failed"
                        );
                        None
                    }
                }
            });
        let aggregation_id = temporal_cover
            .as_ref()
            .and_then(|cover| cover.first())
            .map(|segment| segment.aggregation_id)
            .unwrap_or_else(|| {
                query_config
                    .aggregations
                    .iter()
                    .min_by_key(|reference| reference.temporal_level_ms.unwrap_or(u64::MAX))
                    .expect("matched query config has at least one aggregation")
                    .aggregation_id
            });

        let params = StoreQueryParams {
            metric: query_data.metric.clone(),
            aggregation_id,
            start_timestamp,
            end_timestamp,
            is_exact_query: false,
        };
        let physical_grouping = self
            .streaming_config
            .read()
            .unwrap()
            .get_aggregation_config(aggregation_id)
            .map(|config| config.grouping_labels.clone())
            .unwrap_or_else(KeyByLabelNames::empty);
        let raw_filter = query_data.spatial_filter.as_deref().unwrap_or("");
        let outer_constraints = lifted_outer_group_constraints(raw_filter, &physical_grouping);

        // A one-pane MultipleArg state already is the final mapping
        // `group -> (winning timestamp, original string)`.  Borrow it in
        // place instead of cloning the accumulator, enumerating every key,
        // cloning each key again for lookup, and cloning every string.  A
        // LIMIT without ordering may stop as soon as enough rows have been
        // retained; SQL permits any such rows.  Multi-pane queries retain
        // the established merge path below.
        let statistic = if m.is_max {
            Statistic::ArgMax
        } else {
            Statistic::ArgMin
        };
        let expected_subtype = if statistic == Statistic::ArgMax {
            "argmax"
        } else {
            "argmin"
        };
        let mut borrowed_values: HashMap<Vec<String>, (f64, String)> = HashMap::new();
        let mut borrowed_key_heap = std::collections::BinaryHeap::<KeyByLabelValues>::new();
        let mut incompatible = false;
        let mut visitor = |outer_key: &Option<KeyByLabelValues>,
                           accumulator: &dyn crate::AggregateCore| {
            if !outer_group_matches_constraints(outer_key, &outer_constraints) {
                return;
            }
            let Some(arg) = accumulator
                .as_any()
                .downcast_ref::<MultipleArgAccumulator>()
            else {
                incompatible = true;
                return;
            };
            if arg.sub_type != expected_subtype {
                incompatible = true;
                return;
            }
            for (key, (timestamp, value)) in &arg.values {
                if !key_matches_requested(key) {
                    continue;
                }
                if ordered_group_key_limit {
                    let limit = limit_hint.unwrap_or(usize::MAX);
                    if borrowed_values.contains_key(&key.labels) {
                        continue;
                    }
                    if borrowed_key_heap.len() >= limit {
                        let Some(largest) = borrowed_key_heap.peek() else {
                            continue;
                        };
                        if key >= largest {
                            continue;
                        }
                        let removed = borrowed_key_heap.pop().unwrap();
                        borrowed_values.remove(&removed.labels);
                    }
                    borrowed_key_heap.push(key.clone());
                } else if limit_hint.is_some_and(|limit| borrowed_values.len() >= limit) {
                    break;
                }
                borrowed_values.insert(key.labels.clone(), (*timestamp, value.clone()));
            }
        };
        if temporal_cover.as_ref().is_none_or(|cover| cover.len() == 1) {
            if let Ok(Some(stats)) = self.store.visit_single_pane(
                &params.metric,
                params.aggregation_id,
                params.start_timestamp,
                params.end_timestamp,
                &mut visitor,
            ) {
                if !incompatible {
                    debug!(
                        groups_visited = stats.groups_visited,
                        rows_materialized = borrowed_values.len(),
                        string_payloads_cloned = borrowed_values.len(),
                        accumulator_deep_clones = 0,
                        "borrowed MultipleArg serving fast path"
                    );
                    return Some((m, borrowed_values, end_timestamp));
                }
            }
        }

        let timestamped_map = if let Some(cover) = &temporal_cover {
            info!(
                serving_path = "arg-aggregate-hierarchical-temporal-cover",
                requested_start_ms = start_timestamp,
                requested_end_ms = end_timestamp,
                segment_count = cover.len(),
                segments = ?cover,
                "planned exact ARG aggregate window cover"
            );
            self.query_temporal_cover_buckets(&params.metric, cover, raw_filter, &physical_grouping)
        } else {
            self.execute_store_query_for_outer_groups(&params, raw_filter, &physical_grouping)
        }
        .map_err(|e| {
            warn!("arg-aggregate handler: store query failed: {}", e);
            e
        })
        .ok()?;

        // Multi-pane MultipleArg can also be reduced without cloning boxed
        // accumulators.  With an unordered LIMIT, SQL permits any `limit`
        // groups: choose them from the first non-empty pane and probe only
        // those keys in later panes.  Otherwise retain one winning scalar
        // pair per key.  In both cases the winning string is copied only
        // when it first enters the result or when a later pane replaces it.
        let mut scalar_values: HashMap<Vec<String>, (f64, String)> = HashMap::new();
        let mut incompatible_multi = false;

        // Bounded queries use two distinct passes.  First select up to LIMIT
        // keys from the union of pane keys.  Then, independently for every
        // retained key, inspect every pane and compute its true global
        // extremum.  Keeping selection and reduction separate prevents pane
        // iteration order (and keys first appearing in later panes) from
        // leaving a retained key with a stale per-pane winner.
        if let Some(limit) = limit_hint {
            let mut selected = Vec::<KeyByLabelValues>::with_capacity(limit);
            let mut selected_set = HashSet::<KeyByLabelValues>::with_capacity(limit);
            let trace_key = std::env::var("BGPS_ARG_TRACE_KEY").ok();
            // Trace-only determinism: make the requested key one of the
            // otherwise arbitrary unordered-LIMIT keys so its pane history
            // is observable. This has no effect unless tracing is enabled.
            if let Some(trace_key) = trace_key.as_deref() {
                'trace_select: for buckets in timestamped_map.values() {
                    for (_window, precompute) in buckets {
                        if let Some(arg) =
                            precompute.as_any().downcast_ref::<MultipleArgAccumulator>()
                        {
                            if let Some(key) = arg.values.keys().find(|key| {
                                key_matches_requested(key)
                                    && key.get(0).is_some_and(|value| value == trace_key)
                            }) {
                                selected_set.insert(key.clone());
                                selected.push(key.clone());
                                break 'trace_select;
                            }
                        }
                    }
                }
            }
            let mut ordered_heap = std::collections::BinaryHeap::<KeyByLabelValues>::new();
            'select: for buckets in timestamped_map.values() {
                for (_window, precompute) in buckets {
                    let Some(arg) = precompute.as_any().downcast_ref::<MultipleArgAccumulator>()
                    else {
                        incompatible_multi = true;
                        break 'select;
                    };
                    if arg.sub_type != expected_subtype {
                        incompatible_multi = true;
                        break 'select;
                    }
                    for key in arg.values.keys() {
                        if !key_matches_requested(key) {
                            continue;
                        }
                        if ordered_group_key_limit {
                            if selected_set.contains(key) {
                                continue;
                            }
                            if ordered_heap.len() >= limit {
                                let Some(largest) = ordered_heap.peek() else {
                                    continue;
                                };
                                if key >= largest {
                                    continue;
                                }
                                let removed = ordered_heap.pop().unwrap();
                                selected_set.remove(&removed);
                            }
                            let key = key.clone();
                            selected_set.insert(key.clone());
                            ordered_heap.push(key);
                            continue;
                        }
                        if selected_set.insert(key.clone()) {
                            selected.push(key.clone());
                            if selected.len() >= limit {
                                break 'select;
                            }
                        }
                    }
                }
            }
            if ordered_group_key_limit {
                selected = ordered_heap.into_sorted_vec();
            }

            if !incompatible_multi {
                for key in &selected {
                    let mut winner: Option<(f64, String)> = None;
                    for buckets in timestamped_map.values() {
                        for (window, precompute) in buckets {
                            let Some(arg) =
                                precompute.as_any().downcast_ref::<MultipleArgAccumulator>()
                            else {
                                incompatible_multi = true;
                                break;
                            };
                            let candidate = arg.values.get(key);
                            if trace_key.as_deref() == key.get(0).map(String::as_str) {
                                debug!(
                                    trace_key = %key,
                                    pane_start = window.0,
                                    pane_end = window.1,
                                    present = candidate.is_some(),
                                    stored_timestamp = candidate.map(|entry| entry.0),
                                    stored_value = candidate.map(|entry| entry.1.as_str()),
                                    "bounded multi-pane MultipleArg pane trace"
                                );
                            }
                            if let Some((timestamp, value)) = candidate {
                                let replace = winner.as_ref().is_none_or(|current| {
                                    if m.is_max {
                                        *timestamp > current.0
                                    } else {
                                        *timestamp < current.0
                                    }
                                });
                                if replace {
                                    winner = Some((*timestamp, value.clone()));
                                }
                            }
                        }
                    }
                    if let Some(winner) = winner {
                        if trace_key.as_deref() == key.get(0).map(String::as_str) {
                            debug!(
                                trace_key = %key,
                                chosen_timestamp = winner.0,
                                chosen_value = %winner.1,
                                "bounded multi-pane MultipleArg chosen winner"
                            );
                        }
                        scalar_values.insert(key.labels.clone(), winner);
                    }
                }
            }
        }

        if limit_hint.is_none() {
            for buckets in timestamped_map.values() {
                for (_window, precompute) in buckets {
                    let Some(arg) = precompute.as_any().downcast_ref::<MultipleArgAccumulator>()
                    else {
                        incompatible_multi = true;
                        break;
                    };
                    if arg.sub_type != expected_subtype {
                        incompatible_multi = true;
                        break;
                    }

                    for (key, (timestamp, value)) in &arg.values {
                        if !key_matches_requested(key) {
                            continue;
                        }
                        match scalar_values.entry(key.labels.clone()) {
                            std::collections::hash_map::Entry::Vacant(entry) => {
                                entry.insert((*timestamp, value.clone()));
                            }
                            std::collections::hash_map::Entry::Occupied(mut entry) => {
                                let replace = if m.is_max {
                                    *timestamp > entry.get().0
                                } else {
                                    *timestamp < entry.get().0
                                };
                                if replace {
                                    entry.insert((*timestamp, value.clone()));
                                }
                            }
                        }
                    }
                }
                if incompatible_multi {
                    break;
                }
            }
        }
        if !incompatible_multi {
            debug!(
                rows_materialized = scalar_values.len(),
                accumulator_deep_clones = 0,
                "scalar multi-pane MultipleArg serving fast path"
            );
            return Some((m, scalar_values, end_timestamp));
        }

        // Merge across every window the query range spans into one
        // accumulator per group key - same reasoning, same shared utility,
        // as the classic numeric path (MinMax etc).
        let merged =
            self.merge_precomputed_outputs(&timestamped_map, true, AggregationType::MultipleArg);

        let mut values: HashMap<Vec<String>, (f64, String)> = HashMap::new();
        for (_outer_key, precompute) in &merged {
            // MultipleArg is a keyed accumulator.  The store commonly keeps
            // the whole accumulator under an empty outer store key, while the
            // actual GROUP BY keys live inside it.  Querying with that outer
            // key (`{}`) loses every recoverable string.  Enumerate the
            // accumulator's own keys; retain the outer-key fallback for old
            // layouts that stored one accumulator per group.
            let arg = precompute
                .as_any()
                .downcast_ref::<MultipleArgAccumulator>()?;
            for (key, (timestamp, arg_value)) in &arg.values {
                if !key_matches_requested(key) {
                    continue;
                }
                values.insert(key.labels.clone(), (*timestamp, arg_value.clone()));
                if limit_hint.is_some_and(|limit| values.len() >= limit) {
                    break;
                }
            }
            if limit_hint.is_some_and(|limit| values.len() >= limit) {
                break;
            }
        }

        Some((m, values, end_timestamp))
    }

    /// Core of the groupArray(DISTINCT col) shape (optionally `GROUP BY
    /// <group_col>`) - see `GroupArrayDistinctMatch`. Reads the exact
    /// `SetAggregator` set `get_group_array_distinct_streaming_aggregation_configs`
    /// registers (planner side) and, per group key, formats its member
    /// values as a ClickHouse-style `['a','b']` array string. No FROM-
    /// clause rewrite needed first (unlike `try_execute_arg_agg_branch`) -
    /// this mechanism registers directly against the query's own real
    /// table, the same way MOAS/SELECT DISTINCT do, rather than a derived
    /// virtual table.
    fn try_execute_group_array_distinct_branch(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(GroupArrayDistinctMatch, HashMap<Vec<String>, String>, u64)> {
        let mut m = parse_group_array_distinct_query(query)?;

        // Mirror the planner's own substitution (get_group_array_distinct_
        // streaming_aggregation_configs): `m.column` may be a recognized
        // computed-label expression rather than a bare column - the
        // registered schema already declares the matching synthetic label
        // as a metadata column (the planner added it at registration time),
        // so relabeling here is all that's needed for this incoming query
        // to parse against that same schema and match the registered
        // config.
        if !is_bare_identifier(&m.column) {
            if let Some((label_type, source_col, ..)) = parse_computed_label_shape(&m.column) {
                m.column = format!("computed_{}_{}", label_type, source_col.to_lowercase());
            }
        }

        let schema = match &self.inference_config.read().unwrap().schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            SchemaConfig::PromQL(_) => return None,
            &SchemaConfig::ElasticQueryDSL(_) => return None,
            SchemaConfig::ElasticSQL(sql_schema) => sql_schema.clone(),
        };

        let surrogate = build_group_array_distinct_surrogate(&m);

        let statements = parser::parse_sql(&GenericDialect {}, surrogate.as_str()).ok()?;
        let query_data = SQLPatternParser::new(&schema, time).parse_query(&statements)?;

        let query_config = self.find_query_config_sql(&query_data)?;
        let aggregation_id = query_config.aggregations.first()?.aggregation_id;

        let end_timestamp = self.align_end_timestamp_sql(Self::convert_query_time_to_data_time(
            query_data.time_info.get_start() + query_data.time_info.get_duration(),
        ));
        let duration_ms = (query_data.time_info.get_duration() * 1000.0).round() as u64;
        let start_timestamp = end_timestamp.checked_sub(duration_ms)?;

        let params = StoreQueryParams {
            metric: query_data.metric.clone(),
            aggregation_id,
            start_timestamp,
            end_timestamp,
            is_exact_query: false,
        };

        let timestamped_map = self
            .execute_store_query(&params)
            .map_err(|e| {
                warn!("groupArray(DISTINCT) handler: store query failed: {}", e);
                e
            })
            .ok()?;

        let mut per_group: HashMap<Vec<String>, HashSet<String>> = HashMap::new();
        for (group_key, timestamped_buckets) in timestamped_map {
            // Empty grouping (m.group_by is None) treats every bucket as
            // the one global group, same as handle_select_distinct_sql; a
            // real grouping column (m.group_by is Some) discards a missing
            // key, same as handle_moas_sql.
            let row_key: Vec<String> = if m.group_by.is_some() {
                match group_key {
                    Some(k) if !k.labels.is_empty() => k.labels,
                    _ => continue,
                }
            } else {
                Vec::new()
            };

            let entry = per_group.entry(row_key).or_default();
            for (_bucket, precompute) in timestamped_buckets {
                if let Some(keys) = precompute.get_keys() {
                    for key in keys {
                        if let Some(value) = key.get(0) {
                            if !value.is_empty() {
                                entry.insert(value.to_string());
                            }
                        }
                    }
                }
            }
        }

        let values: HashMap<Vec<String>, String> = per_group
            .into_iter()
            .map(|(key, set)| {
                let mut sorted: Vec<String> = set.into_iter().collect();
                sorted.sort();
                (key, Self::format_clickhouse_string_array(&sorted))
            })
            .collect();

        Some((m, values, end_timestamp))
    }

    /// Renders a ClickHouse-style `['a','b']` array literal - the closest
    /// text representation of groupArray(DISTINCT ...)'s actual return
    /// type available through this label-column-only rendering path (see
    /// `handle_multi_aggregate_all_labels_sql`'s doc comment).
    fn format_clickhouse_string_array(values: &[String]) -> String {
        let quoted: Vec<String> = values
            .iter()
            .map(|v| format!("'{}'", v.replace('\'', "\\'")))
            .collect();
        format!("[{}]", quoted.join(","))
    }

    /// Fused exact-set execution for queries that expose both
    /// `uniqExact(x)` and `groupArray(DISTINCT x)` for the same grouped
    /// population.  The group-array SetAggregator already contains all the
    /// information needed for both outputs, so reading the separately
    /// provisioned cardinality state would only repeat the same work.
    ///
    /// Across panes we union borrowed member references one group at a time,
    /// apply HAVING immediately, and retain only the bounded ORDER BY/LIMIT
    /// winners. Member strings are copied and formatted only for those final
    /// winners.
    fn try_execute_fused_exact_set_topk(
        &self,
        m: &MultiAggregateMatch,
        surrogates: &[String],
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        if m.aggregate_exprs.len() != 2 || surrogates.len() != 2 || m.group_by_cols.len() != 1 {
            return None;
        }

        let group_array_idx = m
            .aggregate_exprs
            .iter()
            .position(|expr| Self::is_group_array_distinct_expr(expr))?;
        let cardinality_idx = 1usize.checked_sub(group_array_idx)?;
        let cardinality_expr = &m.aggregate_exprs[cardinality_idx];
        let cardinality_upper = cardinality_expr.to_uppercase();
        if !cardinality_upper.contains("UNIQEXACT(")
            && !(cardinality_upper.contains("COUNT(") && cardinality_upper.contains("DISTINCT"))
        {
            return None;
        }

        let cardinality_alias = Self::alias_of(cardinality_expr)?;
        Self::alias_of(&m.aggregate_exprs[group_array_idx])?;
        if m.having.len() != 1 || m.having[0].0 != cardinality_alias {
            return None;
        }
        let (order_by, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
        let limit = usize::try_from(limit?).ok()?;
        if limit == 0 {
            let mut labels = m.group_by_cols.clone();
            labels.extend(m.aggregate_exprs.iter().filter_map(|e| Self::alias_of(e)));
            return Some((
                KeyByLabelNames::new(labels),
                QueryResult::vector_without_value(Vec::new(), 0),
            ));
        }
        if order_by.len() != 1 || order_by[0].column != cardinality_alias || order_by[0].ascending {
            return None;
        }

        let mut gad = parse_group_array_distinct_query(&surrogates[group_array_idx])?;
        if gad.group_by.as_deref() != Some(m.group_by_cols[0].as_str()) {
            return None;
        }
        if !is_bare_identifier(&gad.column) {
            if let Some((label_type, source_col, ..)) = parse_computed_label_shape(&gad.column) {
                gad.column = format!("computed_{}_{}", label_type, source_col.to_lowercase());
            }
        }

        let schema = match &self.inference_config.read().unwrap().schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            SchemaConfig::ElasticSQL(sql_schema) => sql_schema.clone(),
            _ => return None,
        };
        let surrogate = build_group_array_distinct_surrogate(&gad);
        let statements = parser::parse_sql(&GenericDialect {}, surrogate.as_str()).ok()?;
        let query_data = SQLPatternParser::new(&schema, time).parse_query(&statements)?;
        let query_config = self.find_query_config_sql(&query_data)?;
        let aggregation_id = query_config.aggregations.first()?.aggregation_id;
        let end_timestamp = self.align_end_timestamp_sql(Self::convert_query_time_to_data_time(
            query_data.time_info.get_start() + query_data.time_info.get_duration(),
        ));
        let duration_ms = (query_data.time_info.get_duration() * 1000.0).round() as u64;
        let start_timestamp = end_timestamp.checked_sub(duration_ms)?;
        let params = StoreQueryParams {
            metric: query_data.metric.clone(),
            aggregation_id,
            start_timestamp,
            end_timestamp,
            is_exact_query: false,
        };
        let timestamped = self.execute_store_query(&params).ok()?;

        // At most LIMIT owned group keys are retained. The per-group union
        // contains references into `timestamped` and is discarded before the
        // next group.
        let (having_alias, having_op, having_threshold) = &m.having[0];
        if having_alias != &cardinality_alias {
            return None;
        }
        let mut retained: Vec<(usize, KeyByLabelValues)> = Vec::with_capacity(limit);
        let mut groups_visited = 0usize;
        let mut qualifying_groups = 0usize;
        let mut incompatible = false;
        for (group_key, panes) in &timestamped {
            let Some(group_key) = group_key.as_ref() else {
                continue;
            };
            groups_visited += 1;
            let mut members: HashSet<&str> = HashSet::new();
            for (_window, accumulator) in panes {
                let Some(set) = accumulator
                    .as_any()
                    .downcast_ref::<SetAggregatorAccumulator>()
                else {
                    incompatible = true;
                    break;
                };
                members.extend(set.member_strings().filter(|value| !value.is_empty()));
            }
            if incompatible {
                break;
            }
            let cardinality = members.len();
            let actual = cardinality as f64;
            let passes = match having_op.as_str() {
                ">" => actual > *having_threshold,
                ">=" => actual >= *having_threshold,
                "<" => actual < *having_threshold,
                "<=" => actual <= *having_threshold,
                "=" => actual == *having_threshold,
                "!=" | "<>" => actual != *having_threshold,
                _ => false,
            };
            if !passes {
                continue;
            }
            qualifying_groups += 1;
            if retained.len() < limit {
                retained.push((cardinality, group_key.clone()));
            } else if let Some((worst_idx, worst)) = retained
                .iter()
                .enumerate()
                .min_by_key(|(_, (count, _))| *count)
            {
                if cardinality > worst.0 {
                    retained[worst_idx] = (cardinality, group_key.clone());
                }
            }
        }
        if incompatible {
            return None;
        }
        retained.sort_by(|a, b| b.0.cmp(&a.0));

        let mut output_names = m.group_by_cols.clone();
        output_names.extend(m.aggregate_exprs.iter().filter_map(|e| Self::alias_of(e)));
        let output_labels = KeyByLabelNames::new(output_names);
        let mut values = Vec::with_capacity(retained.len());
        let mut origin_strings_copied = 0usize;
        for (cardinality, group_key) in retained {
            let panes = timestamped.get(&Some(group_key.clone()))?;
            let mut members: HashSet<&str> = HashSet::new();
            for (_window, accumulator) in panes {
                let set = accumulator
                    .as_any()
                    .downcast_ref::<SetAggregatorAccumulator>()?;
                members.extend(set.member_strings().filter(|value| !value.is_empty()));
            }
            let mut member_strings: Vec<String> =
                members.into_iter().map(ToString::to_string).collect();
            origin_strings_copied += member_strings.len();
            member_strings.sort();
            let array = Self::format_clickhouse_string_array(&member_strings);
            let mut row = group_key.labels.clone();
            for idx in 0..m.aggregate_exprs.len() {
                if idx == cardinality_idx {
                    row.push(cardinality.to_string());
                } else {
                    row.push(array.clone());
                }
            }
            values.push(InstantVectorElement::new(
                KeyByLabelValues::new_with_labels(row),
                0.0,
            ));
        }
        debug!(
            aggregation_id,
            groups_visited,
            qualifying_groups,
            rows_materialized = values.len(),
            maximum_heap_size = limit.min(qualifying_groups),
            exact_set_deep_clones = 0,
            origin_strings_copied,
            "fused borrowed exact-set cardinality/groupArray top-k fast path"
        );
        #[cfg(test)]
        {
            LAST_FUSED_SET_GROUPS_VISITED.store(groups_visited as u64, AtomicOrdering::Relaxed);
            LAST_FUSED_SET_ROWS_MATERIALIZED.store(values.len() as u64, AtomicOrdering::Relaxed);
            LAST_FUSED_SET_MEMBER_STRINGS_COPIED
                .store(origin_strings_copied as u64, AtomicOrdering::Relaxed);
        }
        Some((
            output_labels,
            QueryResult::vector_without_value(values, end_timestamp),
        ))
    }

    /// `round(<agg> * <mult> / sum(<same agg>) OVER (), <decimals>) AS
    /// <alias>` - each group's share of the whole result set's total, see
    /// `GrandTotalPctMatch`. Executes the single base-aggregate surrogate
    /// the planner registered, then computes the total (and each row's
    /// percentage of it) entirely at serve time from that surrogate's own
    /// already-fetched per-key results - no second surrogate, no
    /// ingest-time work, unlike lagInFrame-style window functions which
    /// need a value from a DIFFERENT row (previous-in-partition) and so
    /// genuinely need per-row ingest-time state.
    fn handle_grand_total_pct_sql(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let m = parse_grand_total_pct_query(query)?;
        let surrogate = build_grand_total_pct_surrogate(&m);

        let (context, post) =
            self.build_query_execution_context_sql_with_post_processing(surrogate, None, time)?;
        let (output_labels, result) =
            self.execute_context_prefer_borrowed_multiple_sum(context, &post)?;

        let QueryResult::Vector(InstantVector {
            values, timestamp, ..
        }) = result
        else {
            warn!("grand-total-pct handler: expected instant vector result");
            return None;
        };

        let total: f64 = values.iter().map(|e| e.value).sum();
        let new_values: Vec<InstantVectorElement> = values
            .into_iter()
            .map(|element| {
                let agg_value = element.value;
                let pct = if total == 0.0 {
                    0.0
                } else {
                    clickhouse_round_float(agg_value * m.multiplier / total, m.decimals)
                };
                let mut label_values = element.labels.labels;
                label_values.push(agg_value.to_string());
                InstantVectorElement::new(KeyByLabelValues::new_with_labels(label_values), pct)
            })
            .collect();

        let mut output_label_names = output_labels.labels;
        output_label_names.push(m.agg_alias.clone());
        let output_labels = KeyByLabelNames {
            labels: output_label_names,
        };

        let (order_by, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
        let final_post = SqlPostProcessing {
            aggregation_alias: Some(m.pct_alias.clone()),
            order_by,
            limit,
            having: None,
        };
        let result = final_post.apply(&output_labels, QueryResult::vector(new_values, timestamp));

        Some((output_labels, result))
    }

    /// `row_number() OVER (PARTITION BY <bucket> ORDER BY <cnt> DESC) AS rnk
    /// ... WHERE rnk <= N`, see `BucketedTopNMatch`. The planner registered
    /// one aggregation (key column grouped, window size forced to the
    /// bucket size); this queries it once PER bucket, with the bucket's own
    /// [start, start+bucket_ms) substituted into a fresh copy of the
    /// surrogate each time - since that range exactly equals the
    /// registered window size, the ordinary execution path serves it as a
    /// single un-merged window (ordinary correctness already exercised by
    /// any classic query whose own duration equals its window size), so no
    /// new store-layer code is needed. Ranking and top-N selection happen
    /// here, in memory, per bucket's small already-fetched result.
    fn handle_bucketed_topn_sql(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        use chrono::{DateTime, NaiveDateTime, Utc};

        let m = parse_bucketed_topn_query(query)?;

        let start_ms = NaiveDateTime::parse_from_str(&m.start, "%Y-%m-%d %H:%M:%S")
            .ok()?
            .and_utc()
            .timestamp_millis();
        let end_ms = NaiveDateTime::parse_from_str(&m.end, "%Y-%m-%d %H:%M:%S")
            .ok()?
            .and_utc()
            .timestamp_millis();
        let bucket_ms = m.bucket_ms as i64;
        if bucket_ms <= 0 || start_ms >= end_ms {
            return None;
        }

        // hour -> Vec<(key, count)>, in first-seen (bucket) order so the
        // final ORDER BY hour, rnk renders buckets chronologically even
        // though HashMap iteration itself is unordered.
        let mut bucket_order: Vec<String> = Vec::new();
        let mut per_bucket: HashMap<String, Vec<(String, f64)>> = HashMap::new();

        let mut range_start_ms = start_ms;
        while range_start_ms < end_ms {
            // SQL bucket functions such as toStartOfHour floor to an
            // epoch-aligned boundary. A partial first bucket still carries
            // that boundary as its label, while its state lookup remains
            // restricted to the requested interval.
            let (bucket_label_ms, bucket_end_ms) =
                aligned_bucket_slice(range_start_ms, end_ms, bucket_ms);
            let bucket_start_str = DateTime::<Utc>::from_timestamp_millis(range_start_ms)?
                .format("%Y-%m-%d %H:%M:%S")
                .to_string();
            let bucket_end_str = DateTime::<Utc>::from_timestamp_millis(bucket_end_ms)?
                .format("%Y-%m-%d %H:%M:%S")
                .to_string();
            let bucket_label = DateTime::<Utc>::from_timestamp_millis(bucket_label_ms)?
                .format("%Y-%m-%d %H:%M:%S")
                .to_string();

            let bucket_from_where = m
                .from_where
                .replacen(&m.start, &bucket_start_str, 1)
                .replacen(&m.end, &bucket_end_str, 1);
            let surrogate = format!(
                "SELECT {key}, count(*) AS {alias} {from_where} GROUP BY {key}",
                key = m.key_col,
                alias = m.cnt_alias,
                from_where = bucket_from_where,
            );

            // COUNT DESC top-N is independently finalizable per group. Feed
            // finalized MultipleSum scalars directly into a bounded heap and
            // retain only keys that enter the heap.
            if m.descending {
                if let Some((context, post)) = self
                    .build_query_execution_context_sql_with_post_processing(
                        surrogate.clone(),
                        None,
                        time,
                    )
                {
                    if post.is_noop()
                        && lifted_outer_group_constraints(
                            &context.spatial_filter,
                            &context.grouping_labels,
                        )
                        .is_empty()
                        && literal_constraints_for_labels(
                            &context.spatial_filter,
                            &context.aggregated_labels,
                        )
                        .is_empty()
                    {
                        let params = &context.store_plan.values_query;
                        let order = Arc::new(CardinalityRowOrder {
                            aggregation_alias: Some(m.cnt_alias.clone()),
                            output_labels: vec![m.key_col.clone()],
                            order_by: vec![OrderByItem {
                                column: m.cnt_alias.clone(),
                                ascending: false,
                            }],
                        });
                        let mut collector =
                            BoundedCardinalityCollector::new(m.n as usize, Arc::clone(&order));
                        let mut visit = |key: &KeyByLabelValues, value: f64| {
                            collector.consider(key, value);
                            true
                        };
                        if let Ok(Some(stats)) = self.store.visit_multiple_sum_groups(
                            &params.metric,
                            params.aggregation_id,
                            params.start_timestamp,
                            params.end_timestamp,
                            &mut visit,
                        ) {
                            let (heap_rows, heap_key_clones) = collector.finish();
                            let rows = heap_rows
                                .into_iter()
                                .map(|element| {
                                    let key =
                                        element.labels.labels.first().cloned().unwrap_or_default();
                                    (key, element.value)
                                })
                                .collect::<Vec<_>>();
                            debug!(
                                groups_visited = stats.groups_visited,
                                rows_materialized = rows.len(),
                                maximum_heap_size = rows.len(),
                                boxed_accumulator_clones = stats.boxed_accumulator_clones,
                                group_keys_cloned = stats.group_keys_cloned + heap_key_clones,
                                "streaming MultipleSum bucketed top-k fast path"
                            );
                            if !rows.is_empty() {
                                bucket_order.push(bucket_label.clone());
                                per_bucket.insert(bucket_label, rows);
                            }
                            range_start_ms = bucket_end_ms;
                            continue;
                        }
                    }
                }
            }

            if let Some((output_labels, result)) = self
                .build_query_execution_context_sql_with_post_processing(surrogate, None, time)
                .and_then(|(context, post)| {
                    self.execute_context(context, false, false)
                        .map(|(labels, result)| (labels.clone(), post.apply(&labels, result)))
                })
            {
                if let QueryResult::Vector(InstantVector { values, .. }) = result {
                    if !values.is_empty() {
                        let key_idx = output_labels.labels.iter().position(|l| l == &m.key_col);
                        let rows: Vec<(String, f64)> = values
                            .into_iter()
                            .map(|element| {
                                let key_val = key_idx
                                    .and_then(|i| element.labels.labels.get(i).cloned())
                                    .unwrap_or_default();
                                (key_val, element.value)
                            })
                            .collect();
                        bucket_order.push(bucket_label.clone());
                        per_bucket.insert(bucket_label, rows);
                    }
                }
            }

            range_start_ms = bucket_end_ms;
        }

        let mut values: Vec<InstantVectorElement> = Vec::new();
        for bucket_label in &bucket_order {
            let mut rows = per_bucket.remove(bucket_label).unwrap_or_default();
            rows.sort_by(|a, b| {
                if m.descending {
                    b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal)
                } else {
                    a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal)
                }
            });
            for (rnk, (key_val, cnt)) in rows.into_iter().take(m.n as usize).enumerate() {
                let rnk = (rnk + 1) as f64;
                let label_values = vec![bucket_label.clone(), key_val, cnt.to_string()];
                values.push(InstantVectorElement::new(
                    KeyByLabelValues::new_with_labels(label_values),
                    rnk,
                ));
            }
        }

        let output_labels = KeyByLabelNames {
            labels: vec![
                m.bucket_alias.clone(),
                m.key_col.clone(),
                m.cnt_alias.clone(),
            ],
        };

        let (order_by, limit) = parse_order_by_and_limit(&m.outer_order_by_and_limit);
        let final_post = SqlPostProcessing {
            aggregation_alias: Some(m.rnk_alias.clone()),
            order_by,
            limit,
            having: None,
        };
        let result = final_post.apply(
            &output_labels,
            QueryResult::vector(values, Self::convert_query_time_to_data_time(time)),
        );

        Some((output_labels, result))
    }

    /// `sum(<agg_alias>) OVER (ORDER BY <col>) AS <alias>` over a subquery
    /// that's itself the plain classic single-aggregate shape, see
    /// `RunningTotalMatch`. Executes the inner surrogate (unchanged - it IS
    /// the classic shape), sorts its own results into the window's own
    /// ORDER BY, walks a cumulative sum, then applies the OUTER query's own
    /// ORDER BY/LIMIT for final rendering (which may differ from the
    /// window's sort - the running total's VALUES are fixed by the window
    /// order; only their final display order can differ).
    fn handle_running_total_sql(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let m = parse_running_total_query(query)?;
        let surrogate = build_running_total_surrogate(&m);

        let (context, _post) =
            self.build_query_execution_context_sql_with_post_processing(surrogate, None, time)?;
        let (output_labels, result) = self.execute_context(context, false, false)?;

        let QueryResult::Vector(InstantVector {
            mut values,
            timestamp,
            ..
        }) = result
        else {
            warn!("running-total handler: expected instant vector result");
            return None;
        };

        // window_order_col is always either the aggregate alias (the
        // element's numeric .value) or a group-by column (a label) - both
        // resolvable the same way sort_and_truncate_instant_vector does.
        if m.window_order_col == m.agg_alias {
            values.sort_by(|a, b| {
                b.value
                    .partial_cmp(&a.value)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            if m.window_order_ascending {
                values.reverse();
            }
        } else if let Some(idx) = output_labels
            .labels
            .iter()
            .position(|l| l == &m.window_order_col)
        {
            values.sort_by(|a, b| {
                let av = a.labels.labels.get(idx).map(String::as_str).unwrap_or("");
                let bv = b.labels.labels.get(idx).map(String::as_str).unwrap_or("");
                av.cmp(bv)
            });
            if !m.window_order_ascending {
                values.reverse();
            }
        }

        let mut running = 0.0;
        let new_values: Vec<InstantVectorElement> = values
            .into_iter()
            .map(|element| {
                let agg_value = element.value;
                running += agg_value;
                let mut label_values = element.labels.labels;
                label_values.push(agg_value.to_string());
                InstantVectorElement::new(KeyByLabelValues::new_with_labels(label_values), running)
            })
            .collect();

        let mut output_label_names = output_labels.labels;
        output_label_names.push(m.agg_alias.clone());
        let output_labels = KeyByLabelNames {
            labels: output_label_names,
        };

        let (order_by, limit) = parse_order_by_and_limit(&m.outer_order_by_and_limit);
        let final_post = SqlPostProcessing {
            aggregation_alias: Some(m.running_alias.clone()),
            order_by,
            limit,
            having: None,
        };
        let result = final_post.apply(&output_labels, QueryResult::vector(new_values, timestamp));

        Some((output_labels, result))
    }

    /// `SELECT <cols> FROM ... GROUP BY <same cols> HAVING count(*) <op>
    /// <n>` - no aggregate anywhere in the SELECT list, see
    /// `GroupByHavingCountMatch` / the planner's own handling of this
    /// shape. Builds and executes the same `count(*) AS __having_count__
    /// ... HAVING __having_count__ <op> <n>` surrogate the planner
    /// registered - reusing the ordinary classic single-aggregate + HAVING
    /// serving path unchanged - then drops the hidden count column from
    /// the result (`vector_without_value`, the same mechanism SELECT
    /// DISTINCT uses), since the original query never asked for it.
    fn handle_group_by_having_count_sql(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let m = parse_group_by_having_count_query(query)?;
        let surrogate = build_group_by_having_count_surrogate(&m);

        // Safe only for HAVING + LIMIT without ORDER BY: SQL permits any
        // qualifying subset, so the visitor may stop as soon as LIMIT keys
        // have survived the predicate.
        if let Some(limit) = m
            .order_by_and_limit
            .trim()
            .strip_prefix("LIMIT ")
            .and_then(|n| n.trim().parse::<usize>().ok())
        {
            let (context, post) = self.build_query_execution_context_sql_with_post_processing(
                surrogate.clone(),
                None,
                time,
            )?;
            if post.order_by.is_empty() && post.having.is_some() {
                let output_labels = context.metadata.query_output_labels.clone();
                let params = &context.store_plan.values_query;
                let having = post.having.as_ref().unwrap();
                let mut values = Vec::with_capacity(limit);
                let mut key_clones = 0usize;
                let mut visit = |key: &KeyByLabelValues, value: f64| {
                    if having.op.evaluate(value, having.value) {
                        values.push(InstantVectorElement::new(key.clone(), value));
                        key_clones += 1;
                    }
                    values.len() < limit
                };
                if let Ok(Some(stats)) = self.store.visit_multiple_sum_groups(
                    &params.metric,
                    params.aggregation_id,
                    params.start_timestamp,
                    params.end_timestamp,
                    &mut visit,
                ) {
                    debug!(
                        groups_visited = stats.groups_visited,
                        rows_materialized = values.len(),
                        boxed_accumulator_clones = stats.boxed_accumulator_clones,
                        group_keys_cloned = stats.group_keys_cloned + key_clones,
                        "streaming MultipleSum HAVING/LIMIT fast path"
                    );
                    return Some((
                        output_labels,
                        QueryResult::vector_without_value(values, context.query_time),
                    ));
                }
            }
        }

        let (context, post) =
            self.build_query_execution_context_sql_with_post_processing(surrogate, None, time)?;
        let (output_labels, result) = self.execute_context(context, false, false)?;
        let result = post.apply(&output_labels, result);

        let QueryResult::Vector(InstantVector {
            values, timestamp, ..
        }) = result
        else {
            warn!("group-by-having-count handler: expected instant vector result");
            return None;
        };

        Some((
            output_labels,
            QueryResult::vector_without_value(values, timestamp),
        ))
    }

    /// `SELECT <col>, <agg>(<arg>) AS <alias> FROM ... GROUP BY <col>
    /// HAVING countIf(<cond1>) <op1> <n1> [AND countIf(<cond2>) <op2>
    /// <n2> ...]` - see `HiddenCountifHavingMatch`'s doc comment (q113's
    /// "peers with only withdrawals, no announcements" shape). Executes
    /// the exposed aggregate's own surrogate plus one per hidden countIf
    /// (the same split the planner registered - `build_hidden_countif_having_surrogates`
    /// is shared between both sides), filters the exposed rows by the
    /// hidden branches' resolved values, and renders a result shaped
    /// exactly like an ordinary classic single-aggregate query - the
    /// hidden branches never appear as output columns, only as a filter.
    fn handle_hidden_countif_having_sql(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let m = parse_hidden_countif_having_query(query)?;
        let surrogates = build_hidden_countif_having_surrogates(&m);

        let mut per_surrogate: Vec<(KeyByLabelNames, InstantVector)> = Vec::new();
        for surrogate in &surrogates {
            let (context, post) = self.build_query_execution_context_sql_with_post_processing(
                surrogate.clone(),
                None,
                time,
            )?;
            let (output_labels, result) =
                self.execute_context_prefer_borrowed_multiple_sum(context, &post)?;
            let QueryResult::Vector(vector) = result else {
                warn!("hidden-countIf-HAVING handler: expected instant vector result");
                return None;
            };
            per_surrogate.push((output_labels, vector));
        }

        let (exposed_labels, exposed_vector) = per_surrogate.remove(0);
        let end_timestamp = exposed_vector.timestamp;

        let hidden_maps: Vec<HashMap<Vec<String>, f64>> = per_surrogate
            .iter()
            .map(|(_labels, vector)| {
                vector
                    .values
                    .iter()
                    .map(|e| (e.labels.labels.clone(), e.value))
                    .collect()
            })
            .collect();

        let values: Vec<InstantVectorElement> = exposed_vector
            .values
            .into_iter()
            .filter(|element| {
                m.hidden
                    .iter()
                    .zip(hidden_maps.iter())
                    .all(|((_, op, threshold), map)| {
                        let actual = map.get(&element.labels.labels).copied().unwrap_or(0.0);
                        match op.as_str() {
                            ">" => actual > *threshold,
                            ">=" => actual >= *threshold,
                            "<" => actual < *threshold,
                            "<=" => actual <= *threshold,
                            "=" => actual == *threshold,
                            "!=" | "<>" => actual != *threshold,
                            _ => true,
                        }
                    })
            })
            .collect();

        let (order_by, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
        let post = SqlPostProcessing {
            aggregation_alias: Some(m.alias.clone()),
            order_by,
            limit,
            having: None,
        };
        let result = post.apply(&exposed_labels, QueryResult::vector(values, end_timestamp));

        Some((exposed_labels, result))
    }

    /// `SELECT <outer_col>, count(*) AS <outer_alias> FROM (SELECT
    /// <inner_col>, count(*) AS <inner_alias> FROM ... GROUP BY
    /// <inner_col>) GROUP BY <outer_col>` - see `TwoStageHistogramMatch`'s
    /// doc comment (q078's "how many prefixes had N updates" shape). The
    /// inner query is executed through the ordinary classic pipeline
    /// (exactly as if it had been asked for standalone), then its own
    /// result rows are locally re-aggregated into a histogram - no second
    /// precompute read at all, since the inner query's result set already
    /// carries everything the outer stage needs.
    fn handle_two_stage_histogram_sql(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let m = parse_two_stage_histogram_query(query)?;
        let inner_surrogate = build_two_stage_histogram_inner_surrogate(&m);

        let (context, post) = self.build_query_execution_context_sql_with_post_processing(
            inner_surrogate.clone(),
            None,
            time,
        )?;
        if post.is_noop()
            && lifted_outer_group_constraints(&context.spatial_filter, &context.grouping_labels)
                .is_empty()
            && literal_constraints_for_labels(&context.spatial_filter, &context.aggregated_labels)
                .is_empty()
        {
            let params = &context.store_plan.values_query;
            let mut histogram: HashMap<String, f64> = HashMap::new();
            let mut visit = |_key: &KeyByLabelValues, value: f64| {
                *histogram.entry(value.to_string()).or_insert(0.0) += 1.0;
                true
            };
            if let Ok(Some(stats)) = self.store.visit_multiple_sum_groups(
                &params.metric,
                params.aggregation_id,
                params.start_timestamp,
                params.end_timestamp,
                &mut visit,
            ) {
                let values: Vec<InstantVectorElement> = histogram
                    .into_iter()
                    .map(|(bucket, tally)| {
                        InstantVectorElement::new(
                            KeyByLabelValues::new_with_labels(vec![bucket]),
                            tally,
                        )
                    })
                    .collect();
                let output_labels = KeyByLabelNames::new(vec![m.outer_group_col.clone()]);
                let (order_by, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
                let output = SqlPostProcessing {
                    aggregation_alias: Some(m.outer_alias.clone()),
                    order_by,
                    limit,
                    having: None,
                }
                .apply(
                    &output_labels,
                    QueryResult::vector(values, context.query_time),
                );
                debug!(
                    groups_visited = stats.groups_visited,
                    rows_materialized = match &output {
                        QueryResult::Vector(v) => v.values.len(),
                        _ => 0,
                    },
                    boxed_accumulator_clones = stats.boxed_accumulator_clones,
                    group_keys_cloned = stats.group_keys_cloned,
                    "streaming MultipleSum two-stage histogram fast path"
                );
                return Some((output_labels, output));
            }
        }

        let (context, post) = self.build_query_execution_context_sql_with_post_processing(
            inner_surrogate,
            None,
            time,
        )?;
        let (_inner_labels, inner_result) = self.execute_context(context, false, false)?;
        let inner_result = post.apply(&_inner_labels, inner_result);
        let QueryResult::Vector(inner_vector) = inner_result else {
            warn!("two-stage histogram handler: expected instant vector result");
            return None;
        };

        let mut histogram: HashMap<String, f64> = HashMap::new();
        for element in &inner_vector.values {
            let bucket = element.value.to_string();
            *histogram.entry(bucket).or_insert(0.0) += 1.0;
        }

        let values: Vec<InstantVectorElement> = histogram
            .into_iter()
            .map(|(bucket, tally)| {
                InstantVectorElement::new(KeyByLabelValues::new_with_labels(vec![bucket]), tally)
            })
            .collect();

        let output_labels = KeyByLabelNames::new(vec![m.outer_group_col.clone()]);
        let (order_by, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
        let post = SqlPostProcessing {
            aggregation_alias: Some(m.outer_alias.clone()),
            order_by,
            limit,
            having: None,
        };
        let result = post.apply(
            &output_labels,
            QueryResult::vector(values, inner_vector.timestamp),
        );

        Some((output_labels, result))
    }

    /// Resolves a query text through the same small set of handlers used
    /// to *register* each half of a correlated-IN-subquery split (see
    /// `handle_correlated_in_subquery_sql`) - SELECT DISTINCT, argMax,
    /// then the ordinary classic pipeline (which already covers plain
    /// GROUP BY aggregates and top-k internally). Not the full
    /// `handle_query_sql` dispatch chain: only these three shapes are
    /// ever registered for a correlated-subquery half (see
    /// `get_streaming_aggregation_configs`'s dispatch order and
    /// `normalize_bare_group_by_query`'s doc comment on the planner side),
    /// so trying the rest would just be wasted work.
    fn resolve_correlated_half(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        // `handle_query_sql` always runs this before its own dispatch cascade
        // (see its `let query = self.rewrite_recognized_pattern(&query);`) -
        // an ArgMax half needs the same treatment here, since `handle_arg_agg_sql`
        // -> `try_execute_arg_agg_branch` parses its input directly with no
        // table-name swap of its own; `rewrite_arg_agg_query` (called from
        // within this cascade) is what points it at the derived-value table
        // the planner actually registered the aggregation under. Skipping
        // this made the ArgMax half silently fall through to the generic
        // classic path below, which doesn't know ArgMax's "pack the arg
        // value as an extra label" result shape - producing labels that
        // don't contain the join column at all and making the caller's
        // later `.position(|l| l == &m.join_col)` fail.
        // Same reasoning as handle_query_sql: must be computed from the RAW
        // query, before rewrite_recognized_pattern replaces a computed-
        // GROUP-BY expression with its bare alias, and threaded down
        // explicitly - build_query_execution_context_sql_with_post_processing
        // needs it. Missing here (always None) meant a correlated-IN half
        // that's itself a computed-GROUP-BY query (q129's outer, multi-
        // column origin+communities shape) silently failed to resolve even
        // though the identical query worked fine through handle_query_sql.
        let computed_group_by_alias = parse_computed_group_by_query(query).map(|m| m.alias);
        let query = self.rewrite_recognized_pattern(query);
        let query = query.as_str();
        if let Some(result) = self.handle_select_distinct_sql(query, time) {
            return Some(result);
        }
        if let Some(result) = self.handle_arg_agg_sql(query, time) {
            return Some(result);
        }
        let (context, post) = self.build_query_execution_context_sql_with_post_processing(
            query.to_string(),
            computed_group_by_alias.as_deref(),
            time,
        )?;
        let (output_labels, result) = self.execute_context(context, false, false)?;
        let result = post.apply(&output_labels, result);
        Some((output_labels, result))
    }

    /// `<col> [NOT] IN (SELECT ...)` as a top-level WHERE/HAVING clause -
    /// see `CorrelatedInSubqueryMatch`'s doc comment (q089/q129/q141/q160's
    /// "outer query filtered by set membership in an independently-
    /// summarizable inner query" shape). Both halves are read completely
    /// independently through `resolve_correlated_half` - each was
    /// registered as its own standalone precompute, with no relationship
    /// to each other in the store - and joined here in memory: the
    /// inner's own result rows become a membership set (keyed by whichever
    /// label position matches the join column), and the outer's rows are
    /// filtered by membership (or non-membership, for NOT IN).
    fn handle_correlated_in_subquery_sql(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let m = parse_correlated_in_subquery_query(query)?;

        // A SELECT DISTINCT inner half is already represented by one exact
        // SetAggregator.  Build the membership index directly from its
        // borrowed members, skipping the old sequence of get_keys clones,
        // row construction, global sort, and row-to-HashSet reconstruction.
        // The strings are copied exactly once because the membership index
        // must outlive the store read guard while the outer state is scanned.
        let borrowed_members = parse_select_distinct_query(&m.inner_query).and_then(|distinct| {
            let surrogate = build_select_distinct_surrogate(&distinct);
            let schema = match &self.inference_config.read().unwrap().schema {
                SchemaConfig::SQL(schema) | SchemaConfig::ElasticSQL(schema) => schema.clone(),
                _ => return None,
            };
            let statements = parser::parse_sql(&GenericDialect {}, &surrogate).ok()?;
            let query_data = SQLPatternParser::new(&schema, time).parse_query(&statements)?;
            let config = self.find_query_config_sql(&query_data)?;
            let aggregation_id = config.aggregations.first()?.aggregation_id;
            let physical = self
                .streaming_config
                .read()
                .ok()?
                .get_aggregation_config(aggregation_id)?
                .clone();
            let spatial_filter = query_data.spatial_filter.as_deref().unwrap_or("");
            if !lifted_outer_group_constraints(spatial_filter, &physical.grouping_labels).is_empty()
                || !literal_constraints_for_labels(spatial_filter, &physical.aggregated_labels)
                    .is_empty()
            {
                return None;
            }
            let end = self.align_end_timestamp_sql(Self::convert_query_time_to_data_time(
                query_data.time_info.get_start() + query_data.time_info.get_duration(),
            ));
            let duration = (query_data.time_info.get_duration() * 1000.0).round() as u64;
            let start = end.checked_sub(duration)?;
            let mut members = HashSet::new();
            let mut incompatible = false;
            let mut visitor =
                |_outer: &Option<KeyByLabelValues>, accumulator: &dyn crate::AggregateCore| {
                    let Some(set) = accumulator
                        .as_any()
                        .downcast_ref::<SetAggregatorAccumulator>()
                    else {
                        incompatible = true;
                        return;
                    };
                    for value in set.member_strings() {
                        members.insert(value.to_string());
                    }
                };
            match self.store.visit_single_pane(
                &query_data.metric,
                aggregation_id,
                start,
                end,
                &mut visitor,
            ) {
                Ok(Some(stats)) if !incompatible => {
                    debug!(
                        groups_visited = stats.groups_visited,
                        membership_items = members.len(),
                        membership_structure_builds = 1,
                        intermediate_rows_materialized = 0,
                        exact_set_deep_clones = 0,
                        "borrowed correlated membership build fast path"
                    );
                    Some(members)
                }
                _ => {
                    // Multiple panes still need only one membership index.
                    // Walk the Arc-backed SetAggregator objects directly and
                    // union their members, rather than cloning/merging the
                    // accumulators and materializing an intermediate vector.
                    members.clear();
                    let params = StoreQueryParams {
                        metric: query_data.metric.clone(),
                        aggregation_id,
                        start_timestamp: start,
                        end_timestamp: end,
                        is_exact_query: false,
                    };
                    let timestamped = self.execute_store_query(&params).ok()?;
                    let mut compatible = true;
                    for buckets in timestamped.values() {
                        for (_window, precompute) in buckets {
                            let Some(set) = precompute
                                .as_any()
                                .downcast_ref::<SetAggregatorAccumulator>()
                            else {
                                compatible = false;
                                break;
                            };
                            for value in set.member_strings() {
                                members.insert(value.to_string());
                            }
                        }
                    }
                    compatible.then_some(members)
                }
            }
        });

        let members = if let Some(members) = borrowed_members {
            members
        } else {
            let (inner_labels, inner_result) =
                self.resolve_correlated_half(&m.inner_query, time)?;
            let inner_col_pos = inner_labels
                .labels
                .iter()
                .position(|label| label == &m.join_col)?;
            let QueryResult::Vector(inner_vector) = inner_result else {
                warn!("correlated-IN-subquery handler: expected instant vector result (inner)");
                return None;
            };
            inner_vector
                .values
                .iter()
                .filter_map(|element| element.labels.labels.get(inner_col_pos).cloned())
                .collect()
        };

        let (order_by, limit) = parse_order_by_and_limit(&m.outer_order_by_and_limit);

        // Grouped COUNT/SUM outer halves can be consumed as finalized
        // MultipleSum scalars.  This avoids cloning/merging the accumulator
        // and materializing every outer row before the semi/anti join.  The
        // membership set above is built exactly once; each outer key performs
        // one expected-O(1) probe.
        let outer_alias = parse_computed_group_by_query(&m.outer_scan_query).map(|x| x.alias);
        let rewritten_outer = self.rewrite_recognized_pattern(&m.outer_scan_query);
        if let Some((context, _)) = self.build_query_execution_context_sql_with_post_processing(
            rewritten_outer,
            outer_alias.as_deref(),
            time,
        ) {
            if context.agg_info.aggregation_type_for_value == AggregationType::MultipleSum {
                // Correlated joins whose resource predicate was lifted into the
                // maintained-state key still need the generic executor: it owns
                // the filter/projection semantics for that shared key.  Reading
                // the physical MultipleSum key directly here can compare the
                // membership column at the wrong position (q129).
                if !lifted_outer_group_constraints(
                    &context.spatial_filter,
                    &context.grouping_labels,
                )
                .is_empty()
                    || !literal_constraints_for_labels(
                        &context.spatial_filter,
                        &context.aggregated_labels,
                    )
                    .is_empty()
                {
                    // Fall through to resolve_correlated_half, whose generic
                    // executor filters and projects predicate-shared keys.
                } else {
                    let outer_labels = context.metadata.query_output_labels.clone();
                    if let Some(outer_col_pos) = outer_labels
                        .labels
                        .iter()
                        .position(|label| label == &m.join_col)
                    {
                        let mut values = Vec::new();
                        let mut probes = 0usize;
                        let mut visitor = |key: &KeyByLabelValues, value: f64| {
                            probes += 1;
                            let is_member = key
                                .get(outer_col_pos)
                                .is_some_and(|candidate| members.contains(candidate));
                            let qualifies = if m.negated { !is_member } else { is_member };
                            if qualifies {
                                values.push(InstantVectorElement::new(key.clone(), value));
                            }
                            true
                        };
                        let params = &context.store_plan.values_query;
                        if let Ok(Some(stats)) = self.store.visit_multiple_sum_groups(
                            &params.metric,
                            params.aggregation_id,
                            params.start_timestamp,
                            params.end_timestamp,
                            &mut visitor,
                        ) {
                            let aggregation_alias = order_by
                                .iter()
                                .find(|item| !outer_labels.labels.contains(&item.column))
                                .map(|item| item.column.clone());
                            let post = SqlPostProcessing {
                                aggregation_alias,
                                order_by: order_by.clone(),
                                limit,
                                having: None,
                            };
                            let materialized_rows = values.len();
                            let result = post.apply(
                                &outer_labels,
                                QueryResult::vector(values, context.query_time),
                            );
                            debug!(
                                groups_visited = stats.groups_visited,
                                membership_probes = probes,
                                membership_structure_builds = 1,
                                rows_materialized = materialized_rows,
                                boxed_accumulator_clones = stats.boxed_accumulator_clones,
                                "streaming correlated MultipleSum outer fast path"
                            );
                            return Some((outer_labels, result));
                        }
                    }
                }
            }
        }

        // SELECT DISTINCT outer halves backed by one exact SetAggregator can
        // likewise be scanned in place.  When there is no ORDER BY, LIMIT may
        // stop the scan after enough qualifying keys have been found.
        if let Some(distinct) = parse_select_distinct_query(&m.outer_scan_query) {
            let surrogate = build_select_distinct_surrogate(&distinct);
            let schema = match &self.inference_config.read().unwrap().schema {
                SchemaConfig::SQL(schema) | SchemaConfig::ElasticSQL(schema) => schema.clone(),
                _ => return None,
            };
            if let Ok(statements) = parser::parse_sql(&GenericDialect {}, &surrogate) {
                if let Some(query_data) =
                    SQLPatternParser::new(&schema, time).parse_query(&statements)
                {
                    if let Some(config) = self.find_query_config_sql(&query_data) {
                        if let Some(reference) = config.aggregations.first() {
                            let end = self.align_end_timestamp_sql(
                                Self::convert_query_time_to_data_time(
                                    query_data.time_info.get_start()
                                        + query_data.time_info.get_duration(),
                                ),
                            );
                            let duration =
                                (query_data.time_info.get_duration() * 1000.0).round() as u64;
                            let start = end.checked_sub(duration)?;
                            let mut values = Vec::new();
                            let mut probes = 0usize;
                            let early_limit = if order_by.is_empty() {
                                limit.and_then(|n| usize::try_from(n).ok())
                            } else {
                                None
                            };
                            let mut incompatible = false;
                            let mut visitor = |_outer: &Option<KeyByLabelValues>,
                                               accumulator: &dyn crate::AggregateCore| {
                                let Some(set) = accumulator
                                    .as_any()
                                    .downcast_ref::<SetAggregatorAccumulator>()
                                else {
                                    incompatible = true;
                                    return;
                                };
                                for candidate in set.member_strings() {
                                    if early_limit.is_some_and(|max| values.len() >= max) {
                                        break;
                                    }
                                    probes += 1;
                                    let is_member = members.contains(candidate);
                                    let qualifies = if m.negated { !is_member } else { is_member };
                                    if qualifies {
                                        values.push(InstantVectorElement::new(
                                            KeyByLabelValues::new_with_labels(vec![candidate.to_string()]),
                                            0.0,
                                        ));
                                    }
                                }
                            };
                            if let Ok(Some(stats)) = self.store.visit_single_pane(
                                &query_data.metric,
                                reference.aggregation_id,
                                start,
                                end,
                                &mut visitor,
                            ) {
                                if !incompatible {
                                    let output_labels =
                                        KeyByLabelNames::new(vec![distinct.column.clone()]);
                                    let post = SqlPostProcessing {
                                        aggregation_alias: None,
                                        order_by: order_by.clone(),
                                        limit,
                                        having: None,
                                    };
                                    let materialized_rows = values.len();
                                    let result = post.apply(
                                        &output_labels,
                                        QueryResult::vector_without_value(values, end),
                                    );
                                    debug!(
                                        groups_visited = stats.groups_visited,
                                        membership_probes = probes,
                                        membership_structure_builds = 1,
                                        rows_materialized = materialized_rows,
                                        exact_set_deep_clones = 0,
                                        "streaming correlated SetAggregator outer fast path"
                                    );
                                    return Some((output_labels, result));
                                }
                            }

                            // The full-day store normally spans many panes.
                            // Scan each Arc-backed set in place and deduplicate
                            // across panes; for unordered LIMIT queries stop as
                            // soon as enough distinct qualifying keys exist.
                            let params = StoreQueryParams {
                                metric: query_data.metric.clone(),
                                aggregation_id: reference.aggregation_id,
                                start_timestamp: start,
                                end_timestamp: end,
                                is_exact_query: false,
                            };
                            if let Ok(timestamped) = self.execute_store_query(&params) {
                                let mut multi_values = Vec::new();
                                let mut seen = HashSet::new();
                                let mut multi_probes = 0usize;
                                let mut compatible = true;
                                'panes: for buckets in timestamped.values() {
                                    for (_window, precompute) in buckets {
                                        let Some(set) = precompute
                                            .as_any()
                                            .downcast_ref::<SetAggregatorAccumulator>()
                                        else {
                                            compatible = false;
                                            break 'panes;
                                        };
                                        for candidate in set.member_strings() {
                                            if early_limit
                                                .is_some_and(|max| multi_values.len() >= max)
                                            {
                                                break 'panes;
                                            }
                                            multi_probes += 1;
                                            let is_member = members.contains(candidate);
                                            let qualifies =
                                                if m.negated { !is_member } else { is_member };
                                            if qualifies && seen.insert(candidate.to_string()) {
                                                multi_values.push(InstantVectorElement::new(
                                                    KeyByLabelValues::new_with_labels(vec![
                                                        candidate.to_string(),
                                                    ]),
                                                    0.0,
                                                ));
                                            }
                                        }
                                    }
                                }
                                if compatible {
                                    let output_labels =
                                        KeyByLabelNames::new(vec![distinct.column.clone()]);
                                    let post = SqlPostProcessing {
                                        aggregation_alias: None,
                                        order_by: order_by.clone(),
                                        limit,
                                        having: None,
                                    };
                                    let materialized_rows = multi_values.len();
                                    let result = post.apply(
                                        &output_labels,
                                        QueryResult::vector_without_value(multi_values, end),
                                    );
                                    debug!(
                                        membership_probes = multi_probes,
                                        membership_structure_builds = 1,
                                        rows_materialized = materialized_rows,
                                        exact_set_deep_clones = 0,
                                        "streaming multi-pane correlated SetAggregator outer fast path"
                                    );
                                    return Some((output_labels, result));
                                }
                            }
                        }
                    }
                }
            }
        }

        // Read the complete available outer population.  ORDER BY/LIMIT from
        // the original outer query belongs after membership filtering; doing
        // it inside resolve_correlated_half loses qualifying rows (especially
        // NOT IN when the first k outer rows are all inner members).
        let (outer_labels, outer_result) =
            self.resolve_correlated_half(&m.outer_scan_query, time)?;
        let outer_col_pos = outer_labels.labels.iter().position(|l| l == &m.join_col)?;
        let QueryResult::Vector(outer_vector) = outer_result else {
            warn!("correlated-IN-subquery handler: expected instant vector result (outer)");
            return None;
        };

        let has_value = outer_vector.has_value;
        let end_timestamp = outer_vector.timestamp;
        let values: Vec<InstantVectorElement> = outer_vector
            .values
            .into_iter()
            .filter(|element| {
                let is_member = element
                    .labels
                    .labels
                    .get(outer_col_pos)
                    .is_some_and(|v| members.contains(v));
                if m.negated {
                    !is_member
                } else {
                    is_member
                }
            })
            .collect();

        let result = if has_value {
            QueryResult::vector(values, end_timestamp)
        } else {
            QueryResult::vector_without_value(values, end_timestamp)
        };

        let aggregation_alias = order_by
            .iter()
            .find(|item| !outer_labels.labels.contains(&item.column))
            .map(|item| item.column.clone());
        let post = SqlPostProcessing {
            aggregation_alias,
            order_by,
            limit,
            having: None,
        };
        let result = post.apply(&outer_labels, result);

        Some((outer_labels, result))
    }

    /// `SELECT <week_col>, count(*) AS <outer_alias> FROM (SELECT
    /// toStartOfWeek(<time_col>) AS <week_col>, <prefix_col>,
    /// uniqExact(<origin_col>) AS <cnt_alias> FROM ... GROUP BY <week_col>,
    /// <prefix_col> HAVING <cnt_alias> > <n>) GROUP BY <week_col>` - see
    /// `WeeklyMoasHistogramMatch`'s doc comment (q133's "how many prefixes
    /// were MOAS'd each week" shape). Reads the registered SetAggregator
    /// exactly like `handle_moas_sql` does (one exact origin-set per
    /// (week, prefix) key), but tallies a histogram over `week_col`
    /// instead of rendering each qualifying key's own origin list -
    /// there's no per-prefix output here, only a per-week count of how
    /// many prefixes passed the origins-count HAVING filter.
    fn handle_weekly_moas_histogram_sql(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let mut m = parse_weekly_moas_histogram_query(query)?;
        // Mirror the planner's own substitution (get_weekly_moas_histogram_
        // streaming_aggregation_configs): m.origin_col may be a recognized
        // computed-label expression rather than a bare column.
        if !is_bare_identifier(&m.origin_col) {
            if let Some((label_type, source_col, ..)) = parse_computed_label_shape(&m.origin_col) {
                m.origin_col = format!("computed_{}_{}", label_type, source_col.to_lowercase());
            }
        }
        let surrogate = build_weekly_moas_histogram_inner_surrogate(&m);

        let schema = match &self.inference_config.read().unwrap().schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            SchemaConfig::PromQL(_) => return None,
            &SchemaConfig::ElasticQueryDSL(_) => return None,
            SchemaConfig::ElasticSQL(sql_schema) => sql_schema.clone(),
        };

        let statements = parser::parse_sql(&GenericDialect {}, surrogate.as_str()).ok()?;
        let query_data = SQLPatternParser::new(&schema, time).parse_query(&statements)?;
        let query_config = self.find_query_config_sql(&query_data)?;
        let aggregation_id = query_config.aggregations.first()?.aggregation_id;

        let end_timestamp = self.align_end_timestamp_sql(Self::convert_query_time_to_data_time(
            query_data.time_info.get_start() + query_data.time_info.get_duration(),
        ));
        let duration_ms = (query_data.time_info.get_duration() * 1000.0).round() as u64;
        let start_timestamp = end_timestamp.checked_sub(duration_ms)?;

        let params = StoreQueryParams {
            metric: query_data.metric.clone(),
            aggregation_id,
            start_timestamp,
            end_timestamp,
            is_exact_query: false,
        };

        // Predicate sharing may add the selected resource (for example
        // peer_asn) to the physical grouping. Resolve positions from the
        // maintained state rather than assuming the logical two-column key.
        let physical = self
            .streaming_config
            .read()
            .ok()?
            .get_aggregation_config(aggregation_id)?
            .clone();
        let grouping = physical.grouping_labels;
        let week_pos = grouping.labels.iter().position(|l| l == &m.week_col)?;
        let spatial_filter = query_data.spatial_filter.as_deref().unwrap_or("");
        let outer_constraints = lifted_outer_group_constraints(spatial_filter, &grouping);
        let mut histogram: HashMap<String, f64> = HashMap::new();
        let mut incompatible = false;
        let mut borrowed_groups = 0usize;
        let mut visitor = |group_key: &Option<KeyByLabelValues>,
                           accumulator: &dyn crate::AggregateCore| {
            if !outer_group_matches_constraints(group_key, &outer_constraints) {
                return;
            }
            let Some(group_key) = group_key.as_ref() else {
                incompatible = true;
                return;
            };
            let Some(week) = group_key.get(week_pos) else {
                incompatible = true;
                return;
            };
            let Some(set) = accumulator
                .as_any()
                .downcast_ref::<SetAggregatorAccumulator>()
            else {
                incompatible = true;
                return;
            };
            borrowed_groups += 1;
            let count = set
                .member_strings()
                .filter(|origin| !origin.is_empty())
                .count() as f64;
            let passes = match m.having_op.as_str() {
                ">" => count > m.having_threshold,
                ">=" => count >= m.having_threshold,
                "<" => count < m.having_threshold,
                "<=" => count <= m.having_threshold,
                "=" => count == m.having_threshold,
                "!=" | "<>" => count != m.having_threshold,
                _ => false,
            };
            if passes {
                *histogram.entry(week.to_string()).or_insert(0.0) += 1.0;
            }
        };
        let borrowed = matches!(
            self.store.visit_single_pane(
                &params.metric,
                params.aggregation_id,
                params.start_timestamp,
                params.end_timestamp,
                &mut visitor,
            ),
            Ok(Some(_))
        ) && !incompatible;

        if borrowed {
            debug!(
                groups_visited = borrowed_groups,
                rows_materialized = histogram.len(),
                exact_set_deep_clones = 0,
                origin_strings_copied = 0,
                "borrowed weekly-MOAS histogram fast path"
            );
        } else {
            let timestamped_map = self
                .execute_store_query_for_outer_groups(&params, spatial_filter, &grouping)
                .map_err(|e| {
                    warn!("weekly-MOAS-histogram handler: store query failed: {}", e);
                    e
                })
                .ok()?;
            for (group_key, timestamped_buckets) in &timestamped_map {
                let Some(group_key_values) = group_key.as_ref() else {
                    continue;
                };
                let Some(week_value) = group_key_values.get(week_pos) else {
                    continue;
                };
                // References remain valid while timestamped_map owns the
                // Arc-backed pane accumulators.  Union borrowed member keys
                // for this one (week,prefix) group, count them, then discard
                // the temporary set before moving to the next group.
                let mut origins: HashSet<&str> = HashSet::new();
                let mut compatible = true;
                for (_window, precompute) in timestamped_buckets {
                    let Some(set) = precompute
                        .as_any()
                        .downcast_ref::<SetAggregatorAccumulator>()
                    else {
                        compatible = false;
                        break;
                    };
                    origins.extend(set.member_strings().filter(|origin| !origin.is_empty()));
                }
                if !compatible {
                    warn!("weekly-MOAS fast path found an incompatible accumulator");
                    return None;
                }

                let count = origins.len() as f64;
                let passes = match m.having_op.as_str() {
                    ">" => count > m.having_threshold,
                    ">=" => count >= m.having_threshold,
                    "<" => count < m.having_threshold,
                    "<=" => count <= m.having_threshold,
                    "=" => count == m.having_threshold,
                    "!=" | "<>" => count != m.having_threshold,
                    _ => false,
                };
                if passes {
                    *histogram.entry(week_value.to_string()).or_insert(0.0) += 1.0;
                }
            }
            debug!(
                groups_visited = timestamped_map.len(),
                rows_materialized = histogram.len(),
                exact_set_deep_clones = 0,
                origin_strings_copied = 0,
                "borrowed multi-pane weekly-MOAS histogram fast path"
            );
        }

        let values: Vec<InstantVectorElement> = histogram
            .into_iter()
            .map(|(week, tally)| {
                InstantVectorElement::new(KeyByLabelValues::new_with_labels(vec![week]), tally)
            })
            .collect();

        let output_labels = KeyByLabelNames::new(vec![m.week_col.clone()]);
        let (order_by, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
        let post = SqlPostProcessing {
            aggregation_alias: Some(m.outer_alias.clone()),
            order_by,
            limit,
            having: None,
        };
        let result = post.apply(&output_labels, QueryResult::vector(values, end_timestamp));

        Some((output_labels, result))
    }

    /// Finds the query configuration for a bucketed countIf SQL query.
    ///
    /// This is parallel to `find_query_config_sql`: the classic SQL path matches
    /// one aggregate, while bucketed countIf has one time-bucket expression and
    /// multiple independent count outputs.
    fn find_query_config_sql_bucketed(
        &self,
        query_data: &SQLBucketedCountIfQueryData,
    ) -> Option<QueryConfig> {
        let ic = self.inference_config.read().unwrap();
        let schema = match &ic.schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            SchemaConfig::ElasticSQL(sql_schema) => sql_schema.clone(),
            _ => return None,
        };

        ic.query_configs
            .iter()
            .find(|config| {
                let template_statements =
                    match parser::parse_sql(&GenericDialect {}, config.query.as_str()) {
                        Ok(stmts) => stmts,
                        Err(_) => return false,
                    };

                let template_data = match SQLPatternParser::new(&schema, 0.0)
                    .parse_bucketed_countif_query(&template_statements)
                {
                    Some(data) => data,
                    None => return false,
                };

                query_data.matches_bucketed_pattern(&template_data)
            })
            .cloned()
    }

    fn handle_bucketed_countif_sql(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let schema = match &self.inference_config.read().unwrap().schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            SchemaConfig::PromQL(_) => return None,
            &SchemaConfig::ElasticQueryDSL(_) => return None,
            SchemaConfig::ElasticSQL(sql_schema) => sql_schema.clone(),
        };

        let statements = match parser::parse_sql(&GenericDialect {}, query) {
            Ok(statements) => statements,
            Err(_) => return None,
        };

        let bucketed =
            SQLPatternParser::new(&schema, time).parse_bucketed_countif_query(&statements)?;

        let query_config = self.find_query_config_sql_bucketed(&bucketed)?;

        let output_aggregation_refs = match bucketed_output_aggregation_refs(
            &query_config,
            bucketed.outputs.len(),
            bucketed.bucket_ms,
        ) {
            Some(references) => references,
            None => {
                warn!(
                    outputs = bucketed.outputs.len(),
                    aggregation_refs = query_config.aggregations.len(),
                    bucket_ms = bucketed.bucket_ms,
                    "Bucketed countIf query has no exact one-state-per-output bucket binding"
                );
                return None;
            }
        };

        let end_timestamp = self.align_end_timestamp_sql(Self::convert_query_time_to_data_time(
            bucketed.time_info.get_start() + bucketed.time_info.get_duration(),
        ));
        let duration_ms = (bucketed.time_info.get_duration() * 1000.0).round() as u64;
        let raw_start_timestamp = end_timestamp.checked_sub(duration_ms)?;

        // The output label is the enclosing logical bucket. The store read,
        // however, must begin at the exact SQL range start. Flooring the read
        // itself included the leading partial bucket outside a rolling range
        // (00:00-00:05 for a 00:05-06:05 query).
        let start_timestamp = logical_bucket_start(
            raw_start_timestamp,
            bucketed.bucket_ms,
            bucketed.bucket_offset_ms,
        );

        let mut range_elements = Vec::new();

        for (idx, output) in bucketed.outputs.iter().enumerate() {
            let aggregation_id = output_aggregation_refs[idx].aggregation_id;
            let statistic = if output.cardinality_column.is_some() {
                Statistic::Cardinality
            } else {
                Statistic::Count
            };

            let params = StoreQueryParams {
                metric: bucketed.metric.clone(),
                aggregation_id,
                start_timestamp: raw_start_timestamp,
                end_timestamp,
                is_exact_query: false,
            };

            // Predicate sharing can lift a bounded resource equality (for
            // example `prefix = '…'`) into an outer physical group while the
            // shared state retains `prefix IN (…)`.  A plain store scan would
            // return every resource group and the logical-bucket merge below
            // would add them together.  Push the original query predicate
            // into the outer-group scan so this bucketed query sees only the
            // resource it requested.
            let physical_grouping = self
                .streaming_config
                .read()
                .ok()?
                .get_aggregation_config(aggregation_id)?
                .grouping_labels
                .clone();
            let spatial_filter = bucketed.base_spatial_filter.as_deref().unwrap_or("");

            let temporal_cover = bucketed_output_temporal_cover(
                &query_config,
                output_aggregation_refs[idx],
                bucketed.bucket_ms,
                raw_start_timestamp,
                end_timestamp,
            )
            .map_err(|error| {
                warn!(
                    output = %output.alias,
                    requested_start_ms = raw_start_timestamp,
                    requested_end_ms = end_timestamp,
                    requested_bucket_ms = bucketed.bucket_ms,
                    %error,
                    "Bucketed output temporal-cover planning failed"
                );
                error
            })
            .ok()?;

            let timestamped_map = if let Some(cover) = &temporal_cover {
                self.query_temporal_cover_buckets(
                    &params.metric,
                    cover,
                    spatial_filter,
                    &physical_grouping,
                )
            } else {
                self.execute_store_query_for_outer_groups(
                    &params,
                    spatial_filter,
                    &physical_grouping,
                )
            }
            .map_err(|e| {
                warn!(
                    "Failed to execute bucketed countIf store query for '{}': {}",
                    output.alias, e
                );
                e
            })
            .ok()?;

            // One logical SQL bucket can contain several physical accumulator
            // panes. This is normal when the temporal hierarchy answers an hour
            // with twelve five-minute panes, and can also happen when ingestion
            // flushes multiple fragments for one pane. Merge all of them into
            // the enclosing requested bucket. Keying this map by the physical
            // pane timestamp made q003 read only the first five-minute pane of
            // each hour. Merging accumulators instead of rendered values also
            // preserves cardinality/sketch semantics.
            let mut precomputes_by_bucket: HashMap<
                u64,
                Vec<Box<dyn crate::data_model::AggregateCore>>,
            > = HashMap::new();
            let mut physical_panes = 0usize;
            for (_key, timestamped_buckets) in timestamped_map {
                for ((bucket_start_ts, _bucket_end_ts), precompute) in timestamped_buckets {
                    physical_panes += 1;
                    let logical_start = logical_bucket_start(
                        bucket_start_ts,
                        bucketed.bucket_ms,
                        bucketed.bucket_offset_ms,
                    );
                    precomputes_by_bucket
                        .entry(logical_start)
                        .or_default()
                        .push(precompute.as_ref().clone_boxed_core());
                }
            }

            let logical_buckets = precomputes_by_bucket.len();
            debug!(
                serving_path = "bucketed-logical-merge",
                output = %output.alias,
                aggregation_id,
                physical_panes,
                logical_buckets,
                requested_bucket_ms = bucketed.bucket_ms,
                read_start_timestamp = raw_start_timestamp,
                start_timestamp,
                end_timestamp,
                temporal_cover = ?temporal_cover,
                "BGPiggy bucketed countIf diagnostic"
            );

            let scalar_key = Some(KeyByLabelValues::new_with_labels(vec![]));
            let mut values_by_bucket: HashMap<u64, f64> = HashMap::new();
            for (bucket_start_ts, precomputes) in precomputes_by_bucket {
                let merged = self
                    .merge_accumulators(&precomputes)
                    .map_err(|e| {
                        warn!(
                            "Failed to merge bucketed countIf precomputes for '{}': {}",
                            output.alias, e
                        );
                        e
                    })
                    .ok()?;
                let value = self
                    .query_precompute_for_statistic(
                        merged.as_ref(),
                        &statistic,
                        &scalar_key,
                        &HashMap::new(),
                    )
                    .map_err(|e| {
                        warn!(
                            "Failed to query bucketed countIf precompute for '{}': {}",
                            output.alias, e
                        );
                        e
                    })
                    .ok()?;

                values_by_bucket.insert(bucket_start_ts, value);
            }

            let mut element =
                RangeVectorElement::new(KeyByLabelValues::new_with_labels(vec![output
                    .alias
                    .clone()]));

            let mut ts = start_timestamp;
            while ts < end_timestamp {
                let value = values_by_bucket.get(&ts).copied().unwrap_or(0.0);
                element.add_sample(ts, value);
                ts += bucketed.bucket_ms;
            }

            range_elements.push(element);
        }

        // ORDER BY / LIMIT post-processing: every element in
        // `range_elements` shares the same time-ordered sample sequence by
        // construction (the loop above walks the same bucket timestamps
        // for each output), so a single permutation - computed once
        // against whichever output the ORDER BY names, or against the
        // timestamps themselves for the bucket column - applies identically
        // to every element and keeps them aligned by position.
        if !range_elements.is_empty() {
            let n = range_elements[0].samples.len();
            let mut order: Vec<usize> = (0..n).collect();

            if let Some(item) = bucketed.order_by.first() {
                let out_idx = bucketed.outputs.iter().position(|o| o.alias == item.column);
                let value_of = |i: usize| -> f64 {
                    match out_idx {
                        Some(idx) => range_elements[idx].samples[i].value,
                        None => range_elements[0].samples[i].timestamp as f64,
                    }
                };
                order.sort_by(|&a, &b| {
                    let ord = value_of(a)
                        .partial_cmp(&value_of(b))
                        .unwrap_or(std::cmp::Ordering::Equal);
                    if item.ascending {
                        ord
                    } else {
                        ord.reverse()
                    }
                });
            }

            if let Some(limit) = bucketed.limit {
                order.truncate(limit as usize);
            }

            let is_identity = order.len() == n && order.iter().enumerate().all(|(i, &o)| i == o);
            if !is_identity {
                for element in &mut range_elements {
                    element.samples = order.iter().map(|&i| element.samples[i].clone()).collect();
                }
            }
        }

        let output_labels = KeyByLabelNames::new(vec!["output".to_string()]);
        let result = if bucketed.bucket_is_date {
            QueryResult::matrix_with_date_buckets(range_elements)
        } else {
            QueryResult::matrix(range_elements)
        };
        Some((output_labels, result))
    }

    /// Alias of a `<expr> AS <alias>` SELECT-list item, e.g.
    /// "uniqExact(prefix) AS distinct_prefixes" -> "distinct_prefixes".
    fn alias_of(expr: &str) -> Option<String> {
        let lower = expr.to_lowercase();
        let as_idx = lower.rfind(" as ")?;
        Some(expr[as_idx + 4..].trim().to_string())
    }

    /// Serves a derived-ratio query (e.g. `countIf(op='W') / greatest(countIf(op='A'), 1)
    /// AS ratio`, or `count(*) / 6.0 AS avg_per_hour`) by running its 1-2
    /// underlying aggregates as independent single-aggregate surrogates -
    /// same split/registration `handle_multi_aggregate_sql` uses - then
    /// computing the ratio (and, if present, the `<alias>+<alias> <op> <n>`
    /// HAVING) from their joined per-key results. A key present in one
    /// surrogate's output but not the other's (e.g. a peer with
    /// announcements but zero withdrawals) is treated as 0 on the missing
    /// side, matching countIf's own "no matching rows -> 0" semantics.
    fn handle_derived_ratio_sql(
        &self,
        query: &str,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let m = parse_derived_ratio_query(query)?;
        let surrogates = build_derived_ratio_surrogates(&m);

        let mut per_surrogate: Vec<(KeyByLabelNames, InstantVector)> = Vec::new();
        for surrogate in &surrogates {
            let Some((context, post)) = self
                .build_query_execution_context_sql_with_post_processing(
                    surrogate.clone(),
                    None,
                    time,
                )
            else {
                warn!("derived-ratio handler: failed to build execution context for surrogate");
                return None;
            };
            let Some((output_labels, result)) =
                self.execute_context_prefer_borrowed_multiple_sum(context, &post)
            else {
                warn!("derived-ratio handler: failed to execute context for surrogate");
                return None;
            };
            let QueryResult::Vector(vector) = result else {
                warn!("derived-ratio handler: expected instant vector result");
                return None;
            };
            per_surrogate.push((output_labels, vector));
        }

        // surrogates[0] is always the numerator (build_derived_ratio_surrogates'
        // fixed order); surrogates[1], if present, is the denominator.
        let (numerator_labels, numerator_vector) = &per_surrogate[0];
        let end_timestamp = numerator_vector.timestamp;
        let group_label_names = numerator_labels.labels.clone();

        let numerator_map: HashMap<Vec<String>, f64> = numerator_vector
            .values
            .iter()
            .map(|e| (e.labels.labels.clone(), e.value))
            .collect();
        let denominator_map: Option<HashMap<Vec<String>, f64>> =
            per_surrogate.get(1).map(|(_, vector)| {
                vector
                    .values
                    .iter()
                    .map(|e| (e.labels.labels.clone(), e.value))
                    .collect()
            });

        let mut all_keys: HashSet<Vec<String>> = numerator_map.keys().cloned().collect();
        if let Some(dm) = &denominator_map {
            all_keys.extend(dm.keys().cloned());
        }

        let mut output_label_names = group_label_names;
        if m.numerator.exposed_alias.is_some() {
            output_label_names.push(Self::alias_of(&surrogates[0]).unwrap_or_default());
        }
        if let RatioDenominator::Aggregate { component, .. } = &m.denominator {
            if component.exposed_alias.is_some() {
                output_label_names.push(Self::alias_of(&surrogates[1]).unwrap_or_default());
            }
        }

        let mut values: Vec<InstantVectorElement> = Vec::new();
        for key in all_keys {
            let numerator_value = numerator_map.get(&key).copied().unwrap_or(0.0);
            let denominator_raw = match &m.denominator {
                RatioDenominator::Constant(_) => None,
                RatioDenominator::Aggregate { .. } => Some(
                    denominator_map
                        .as_ref()
                        .and_then(|dm| dm.get(&key))
                        .copied()
                        .unwrap_or(0.0),
                ),
            };

            if let Some((op, threshold)) = &m.having_sum {
                // Only reachable when the denominator is an exposed
                // aggregate (see parse_derived_ratio_query), so
                // denominator_raw is always Some here.
                let sum = numerator_value + denominator_raw.unwrap_or(0.0);
                let keep = match op.as_str() {
                    ">" => sum > *threshold,
                    ">=" => sum >= *threshold,
                    "<" => sum < *threshold,
                    "<=" => sum <= *threshold,
                    "=" => sum == *threshold,
                    "!=" | "<>" => sum != *threshold,
                    _ => true,
                };
                if !keep {
                    continue;
                }
            }

            let denominator_value = match &m.denominator {
                RatioDenominator::Constant(c) => *c,
                RatioDenominator::Aggregate { floor, .. } => {
                    let raw = denominator_raw.unwrap_or(0.0);
                    floor.map_or(raw, |f| raw.max(f))
                }
            };
            let mut ratio = if denominator_value == 0.0 {
                0.0
            } else {
                (numerator_value * m.multiplier) / denominator_value
            };
            if let Some(decimals) = m.decimals {
                ratio = clickhouse_round_float(ratio, decimals);
            }

            let mut label_values = key.clone();
            if m.numerator.exposed_alias.is_some() {
                label_values.push(numerator_value.to_string());
            }
            if let RatioDenominator::Aggregate { component, .. } = &m.denominator {
                if component.exposed_alias.is_some() {
                    label_values.push(denominator_raw.unwrap_or(0.0).to_string());
                }
            }
            values.push(InstantVectorElement::new(
                KeyByLabelValues::new_with_labels(label_values),
                ratio,
            ));
        }

        let output_labels = KeyByLabelNames {
            labels: output_label_names,
        };

        let (order_by, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
        let post = SqlPostProcessing {
            aggregation_alias: Some(m.ratio_alias.clone()),
            order_by,
            limit,
            having: None,
        };
        let result = post.apply(&output_labels, QueryResult::vector(values, end_timestamp));

        Some((output_labels, result))
    }

    /// Serves a multi-aggregate classic query (e.g. `SELECT k1, k2, count()
    /// AS a, uniqExact(v) AS b FROM ... GROUP BY k1, k2`) by splitting it
    /// into N independent single-aggregate surrogates - the same split the
    /// planner uses to plan and separately register each one (see
    /// generate_sql_plan in the planner crate) - and running each through
    /// the existing single-aggregate execution path unchanged. Each
    /// surrogate's own text is what's registered in inference_config.yaml,
    /// so the ordinary structural matcher (find_query_config_sql) finds it
    /// directly. Results are merged back into one row per group key: the
    /// first aggregate's value stays the primary numeric value, and every
    /// other aggregate's value is appended to the output labels (matching
    /// the format handle_moas_sql already established for "more than one
    /// output value per row").
    /// Execute an all-numeric multi-aggregate whose branches are maintained
    /// as `MultipleSum` maps without first materializing one full vector per
    /// branch. q026 and q063 previously scanned each map into an
    /// `InstantVector`, built another HashMap for every non-final branch,
    /// joined those populations, and only then applied HAVING/LIMIT. This
    /// path accumulates branch scalars into one keyed row, applies HAVING
    /// before rendering, and retains the existing SQL ordering semantics.
    fn try_execute_fused_multiple_sum_multi_aggregate(
        &self,
        m: &MultiAggregateMatch,
        surrogates: &[String],
        computed_group_by_alias: Option<&str>,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        if surrogates.len() != m.aggregate_exprs.len() || surrogates.len() < 2 {
            return None;
        }

        let semantic_group_labels: Vec<String> = m
            .group_by_cols
            .iter()
            .map(|column| Self::alias_of(column).unwrap_or_else(|| column.trim().to_string()))
            .collect();
        if semantic_group_labels.is_empty() {
            return None;
        }

        let mut branches = Vec::with_capacity(surrogates.len());
        let mut end_timestamp = 0;
        for surrogate in surrogates {
            let (context, _post) = self.build_query_execution_context_sql_with_post_processing(
                surrogate.clone(),
                computed_group_by_alias,
                time,
            )?;
            if context.agg_info.aggregation_type_for_value != AggregationType::MultipleSum
                || context.store_plan.keys_query.is_some()
            {
                return None;
            }
            if !lifted_outer_group_constraints(&context.spatial_filter, &context.grouping_labels)
                .is_empty()
            {
                return None;
            }
            let positions: Option<Vec<usize>> = semantic_group_labels
                .iter()
                .map(|wanted| {
                    context
                        .metadata
                        .query_output_labels
                        .labels
                        .iter()
                        .position(|actual| actual == wanted)
                })
                .collect();
            branches.push((context, positions?));
            end_timestamp = end_timestamp.max(branches.last()?.0.query_time);
        }

        let branch_count = branches.len();
        let last_index = branch_count - 1;
        let mut combined: HashMap<KeyByLabelValues, (Vec<f64>, Vec<bool>)> = HashMap::new();
        let mut panes_read = 0usize;
        let mut groups_visited = 0usize;
        let mut store_key_clones = 0usize;
        let mut non_anchor_key_clones = 0usize;

        // The legacy join is anchored on the final branch: groups absent from
        // that branch never reach the result. Visit that branch first, then
        // probe the retained keys from the other branches. q063's final
        // branch is withdrawals, which is much smaller than announcements;
        // this avoids retaining every announcement-only prefix. When the
        // physical key is already in semantic GROUP BY order (the common
        // single-key case), HashMap::get_mut accepts the borrowed store key,
        // so non-anchor scans allocate and clone no keys at all.
        let branch_order = std::iter::once(last_index).chain(0..last_index);
        for branch_index in branch_order {
            let (context, positions) = &branches[branch_index];
            let literal_constraints =
                literal_constraints_for_labels(&context.spatial_filter, &context.aggregated_labels);
            let identity_positions = positions.len() == semantic_group_labels.len()
                && positions.len() == context.metadata.query_output_labels.labels.len()
                && positions.iter().copied().eq(0..positions.len());
            let params = &context.store_plan.values_query;
            let mut consume_range = |aggregation_id: u64, start: u64, end: u64| -> Option<()> {
                let mut visitor = |key: &KeyByLabelValues, value: f64| {
                    if !key_matches_literal_constraints(key, &literal_constraints) {
                        return true;
                    }
                    if branch_index == last_index {
                        let semantic_key = if identity_positions {
                            key.clone()
                        } else {
                            let Some(labels) = positions
                                .iter()
                                .map(|&position| key.labels.get(position).cloned())
                                .collect::<Option<Vec<_>>>()
                            else {
                                return false;
                            };
                            KeyByLabelValues::new_with_labels(labels)
                        };
                        let entry = combined.entry(semantic_key).or_insert_with(|| {
                            (vec![0.0; branch_count], vec![false; branch_count])
                        });
                        entry.0[branch_index] += value;
                        entry.1[branch_index] = true;
                    } else if identity_positions {
                        if let Some(entry) = combined.get_mut(key) {
                            entry.0[branch_index] += value;
                            entry.1[branch_index] = true;
                        }
                    } else {
                        let Some(labels) = positions
                            .iter()
                            .map(|&position| key.labels.get(position).cloned())
                            .collect::<Option<Vec<_>>>()
                        else {
                            return false;
                        };
                        non_anchor_key_clones += 1;
                        let semantic_key = KeyByLabelValues::new_with_labels(labels);
                        if let Some(entry) = combined.get_mut(&semantic_key) {
                            entry.0[branch_index] += value;
                            entry.1[branch_index] = true;
                        }
                    }
                    true
                };
                let stats = self
                    .store
                    .visit_multiple_sum_pane_entries(
                        &params.metric,
                        aggregation_id,
                        start,
                        end,
                        &mut visitor,
                    )
                    .ok()??;
                panes_read += stats.panes_read;
                groups_visited += stats.groups_visited;
                store_key_clones += stats.group_keys_cloned;
                Some(())
            };

            if let Some(cover) = &context.store_plan.values_temporal_cover {
                for segment in cover {
                    consume_range(segment.aggregation_id, segment.start_ms, segment.end_ms)?;
                }
            } else {
                consume_range(
                    params.aggregation_id,
                    params.start_timestamp,
                    params.end_timestamp,
                )?;
            }
        }

        let aliases: Vec<String> = m
            .aggregate_exprs
            .iter()
            .map(|expr| Self::alias_of(expr).unwrap_or_else(|| expr.clone()))
            .collect();
        let alias_positions: HashMap<&str, usize> = aliases
            .iter()
            .enumerate()
            .map(|(index, alias)| (alias.as_str(), index))
            .collect();
        let passes_having = |values: &[f64]| {
            m.having.iter().all(|(alias, op, threshold)| {
                let actual = alias_positions
                    .get(alias.as_str())
                    .and_then(|index| values.get(*index))
                    .copied()
                    .unwrap_or(0.0);
                match op.as_str() {
                    ">" => actual > *threshold,
                    ">=" => actual >= *threshold,
                    "<" => actual < *threshold,
                    "<=" => actual <= *threshold,
                    "=" => actual == *threshold,
                    "!=" | "<>" => actual != *threshold,
                    _ => true,
                }
            })
        };

        let mut output_label_names = semantic_group_labels;
        output_label_names.extend(aliases.iter().take(last_index).cloned());
        let output_labels = KeyByLabelNames {
            labels: output_label_names,
        };
        let (mut order_by, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
        let bounded_sum_order = m
            .order_by_sum
            .as_ref()
            .and_then(|(left, right, descending)| {
                let limit = usize::try_from(limit?).ok()?;
                let left = *alias_positions.get(left.as_str())?;
                let right = *alias_positions.get(right.as_str())?;
                Some((left, right, *descending, limit))
            });
        let mut values = Vec::new();
        let mut qualifying_numeric_rows = Vec::new();
        let mut rows_after_having = 0usize;
        let anchor_groups = combined.len();
        for (group, (branch_values, present)) in combined {
            // Preserve the legacy join's anchor semantics: the final branch
            // supplied the result population and missing earlier branches
            // were zero-filled.
            if !present[last_index] || !passes_having(&branch_values) {
                continue;
            }
            rows_after_having += 1;
            if bounded_sum_order.is_some() {
                qualifying_numeric_rows.push((group, branch_values));
                continue;
            }
            let mut rendered = group.labels;
            rendered.extend(
                branch_values
                    .iter()
                    .take(last_index)
                    .map(ToString::to_string),
            );
            values.push(InstantVectorElement::new(
                KeyByLabelValues::new_with_labels(rendered),
                branch_values[last_index],
            ));
        }
        if let Some((left, right, descending, limit)) = bounded_sum_order {
            qualifying_numeric_rows.sort_unstable_by(|(_, a), (_, b)| {
                let av = a[left] + a[right];
                let bv = b[left] + b[right];
                let order = av.total_cmp(&bv);
                if descending {
                    order.reverse()
                } else {
                    order
                }
            });
            qualifying_numeric_rows.truncate(limit);
            values.reserve(qualifying_numeric_rows.len());
            for (group, branch_values) in qualifying_numeric_rows {
                let mut rendered = group.labels;
                rendered.extend(
                    branch_values
                        .iter()
                        .take(last_index)
                        .map(ToString::to_string),
                );
                values.push(InstantVectorElement::new(
                    KeyByLabelValues::new_with_labels(rendered),
                    branch_values[last_index],
                ));
            }
            // The exact numeric rows were already ordered and bounded before
            // string rendering, so the generic post-processor has no work.
            order_by.clear();
        }
        #[cfg(test)]
        LAST_FUSED_MULTISUM_ROWS_AFTER_HAVING
            .store(rows_after_having as u64, AtomicOrdering::Relaxed);
        #[cfg(test)]
        LAST_FUSED_MULTISUM_ANCHOR_GROUPS.store(anchor_groups as u64, AtomicOrdering::Relaxed);
        #[cfg(test)]
        LAST_FUSED_MULTISUM_NON_ANCHOR_KEY_CLONES
            .store(non_anchor_key_clones as u64, AtomicOrdering::Relaxed);

        let last_alias = aliases.last().cloned();
        let resolve_alias = |element: &InstantVectorElement, alias: &str| -> f64 {
            if last_alias.as_deref() == Some(alias) {
                element.value
            } else {
                output_labels
                    .labels
                    .iter()
                    .position(|label| label == alias)
                    .and_then(|position| element.labels.labels.get(position))
                    .and_then(|value| value.parse::<f64>().ok())
                    .unwrap_or(0.0)
            }
        };

        if bounded_sum_order.is_none() {
            if let Some((left, right, descending)) = &m.order_by_sum {
                values.sort_by(|a, b| {
                    let av = resolve_alias(a, left) + resolve_alias(a, right);
                    let bv = resolve_alias(b, left) + resolve_alias(b, right);
                    let order = av.partial_cmp(&bv).unwrap_or(Ordering::Equal);
                    if *descending {
                        order.reverse()
                    } else {
                        order
                    }
                });
                order_by.clear();
            }
        }
        let post = SqlPostProcessing {
            aggregation_alias: last_alias,
            order_by,
            limit,
            having: None,
        };
        let rows_materialized = values.len();
        let result = post.apply(&output_labels, QueryResult::vector(values, end_timestamp));
        info!(
            serving_path = "fused-multiple-sum-multi-aggregate",
            branches = branch_count,
            panes_read,
            groups_visited,
            store_key_clones,
            anchor_groups,
            non_anchor_key_clones,
            rows_after_having,
            rows_materialized,
            "anchor-first fused numeric multi-aggregate serving fast path"
        );
        Some((output_labels, result))
    }

    /// Candidate-first execution for an approximate composite top-k such as
    /// q026. The planner marks the ORDER BY branch as
    /// `CountMinSketchWithHeap`; this method requests an oversampled heap,
    /// then probes the exact MultipleSum branches only for those candidate
    /// keys. It avoids enumerating every prefix from every countIf state.
    fn try_execute_candidate_first_multi_aggregate(
        &self,
        m: &MultiAggregateMatch,
        surrogates: &[String],
        computed_group_by_alias: Option<&str>,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        if m.group_by_cols.is_empty() || surrogates.len() != m.aggregate_exprs.len() {
            return None;
        }
        let (order_by, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
        let semantic_group_labels: Vec<String> = m
            .group_by_cols
            .iter()
            .map(|column| Self::alias_of(column).unwrap_or_else(|| column.trim().to_string()))
            .collect();
        let deterministic_group_tiebreakers = order_by.iter().skip(1).all(|item| {
            semantic_group_labels
                .iter()
                .any(|label| label == &item.column)
        });
        if order_by.is_empty() || order_by[0].ascending || !deterministic_group_tiebreakers {
            return None;
        }
        let limit = usize::try_from(limit?).ok()?;
        if limit == 0 {
            return None;
        }
        let ranking_alias = &order_by[0].column;
        let aliases: Vec<String> = m
            .aggregate_exprs
            .iter()
            .map(|expr| Self::alias_of(expr).unwrap_or_else(|| expr.clone()))
            .collect();
        let ranking_index = aliases.iter().position(|alias| alias == ranking_alias)?;

        // Composite top-k queries may apply HAVING only after several exact
        // branches have been joined. Expose the planner's oversampled heap so
        // qualifying lower-ranked keys are not discarded before that join.
        let candidate_limit = limit.saturating_mul(64);
        let candidate_query = format!(
            "{} ORDER BY {} DESC LIMIT {}",
            surrogates[ranking_index], ranking_alias, candidate_limit
        );
        let (candidate_context, _candidate_post) = self
            .build_query_execution_context_sql_with_post_processing(
                candidate_query,
                computed_group_by_alias,
                time,
            )?;
        if candidate_context.agg_info.aggregation_type_for_value
            != AggregationType::CountMinSketchWithHeap
        {
            return None;
        }
        let candidate_labels = candidate_context.metadata.query_output_labels.clone();
        // Store keys are canonicalized (normally alphabetically), whereas
        // SQL result columns must retain the query's GROUP BY order.  A
        // single-column top-k hid this distinction.  Keep the canonical key
        // for probing sibling accumulators, and remember how to render it in
        // semantic order for multi-column shapes such as
        // GROUP BY peer_ip, peer_asn.
        let semantic_positions: Option<Vec<usize>> = semantic_group_labels
            .iter()
            .map(|wanted| {
                candidate_labels
                    .labels
                    .iter()
                    .position(|actual| actual == wanted)
            })
            .collect();
        let semantic_positions = semantic_positions?;

        // A predicate-shared state can cover several dashboard resources even
        // when this particular query asks for exactly one of them, e.g.
        // `GROUP BY prefix` together with `WHERE prefix = 'p1'`.  In that
        // shape the requested key is already known; requiring it to also be
        // present in the bounded top-k heap can incorrectly return no rows.
        // The CMS still contains an estimate for every observed key, so probe
        // the fully constrained internal key directly across all selected
        // panes.  Unbounded ranking queries continue to use the heap below.
        let literal_constraints = literal_constraints_for_labels(
            &candidate_context.spatial_filter,
            &candidate_context.aggregated_labels,
        );
        let direct_candidate_key = (candidate_context.grouping_labels.is_empty()
            && !candidate_context.aggregated_labels.is_empty()
            && literal_constraints.len() == candidate_context.aggregated_labels.labels.len())
        .then(|| {
            let mut values = vec![String::new(); candidate_context.aggregated_labels.labels.len()];
            for (position, value) in &literal_constraints {
                values[*position] = value.clone();
            }
            KeyByLabelValues::new_with_labels(values)
        });

        let candidate_vector = if let Some(key) = direct_candidate_key {
            let params = &candidate_context.store_plan.values_query;
            let mut estimate = 0.0;
            let mut panes_read = 0usize;
            let mut consume = |timestamped: crate::stores::TimestampedBucketsMap| -> Option<()> {
                for panes in timestamped.values() {
                    for (_window, precompute) in panes {
                        let sketch = precompute.as_any().downcast_ref::<
                            crate::precompute_operators::CountMinSketchWithHeapAccumulator,
                        >()?;
                        estimate += sketch.query_key(&key);
                        panes_read += 1;
                    }
                }
                Some(())
            };
            if let Some(cover) = &candidate_context.store_plan.values_temporal_cover {
                for segment in cover {
                    consume(
                        self.store
                            .query_precomputed_output(
                                &params.metric,
                                segment.aggregation_id,
                                segment.start_ms,
                                segment.end_ms,
                            )
                            .ok()?,
                    )?;
                }
            } else {
                consume(self.execute_store_query(params).ok()?)?;
            }
            info!(
                serving_path = "predicate-probed-cms-candidate",
                aggregation_id = params.aggregation_id,
                panes_read,
                estimate,
                key = ?key.labels,
                "probed a fully constrained CMS key without relying on heap membership"
            );
            InstantVector {
                values: (estimate > 0.0)
                    .then(|| InstantVectorElement::new(key, estimate))
                    .into_iter()
                    .collect(),
                timestamp: candidate_context.query_time,
                has_value: true,
            }
        } else {
            let aggregation_id = candidate_context.store_plan.values_query.aggregation_id;
            let grouping_labels = candidate_context.grouping_labels.labels.clone();
            let aggregated_labels = candidate_context.aggregated_labels.labels.clone();
            let spatial_filter = candidate_context.spatial_filter.clone();
            let (labels, candidate_result) =
                self.execute_context(candidate_context, true, false)?;
            let QueryResult::Vector(candidate_vector) = candidate_result else {
                return None;
            };
            if labels.labels != candidate_labels.labels {
                return None;
            }
            if candidate_vector.values.is_empty() {
                warn!(
                    aggregation_id,
                    grouping_labels = ?grouping_labels,
                    aggregated_labels = ?aggregated_labels,
                    spatial_filter,
                    "candidate-first ranking branch produced no heap candidates"
                );
            }
            candidate_vector
        };
        let initial_candidate_count = candidate_vector.values.len();
        let mut rows: HashMap<Vec<String>, Vec<f64>> = candidate_vector
            .values
            .into_iter()
            .map(|row| {
                let mut values = vec![0.0; surrogates.len()];
                values[ranking_index] = row.value;
                (row.labels.labels, values)
            })
            .collect();
        let mut candidate_keys: Vec<KeyByLabelValues> = rows
            .keys()
            .cloned()
            .map(KeyByLabelValues::new_with_labels)
            .collect();
        let mut candidate_key_set: HashSet<KeyByLabelValues> =
            candidate_keys.iter().cloned().collect();
        let mut end_timestamp = candidate_vector.timestamp;

        for (branch_index, surrogate) in surrogates.iter().enumerate() {
            if branch_index == ranking_index {
                continue;
            }
            let (context, _post) = self.build_query_execution_context_sql_with_post_processing(
                surrogate.clone(),
                computed_group_by_alias,
                time,
            )?;
            if context.agg_info.aggregation_type_for_value != AggregationType::MultipleSum {
                return None;
            }
            end_timestamp = end_timestamp.max(context.query_time);
            // Predicate sharing may lift a resource predicate into the
            // physical outer key. In that layout, accumulator-internal keys
            // cannot be probed directly with the ranking sketch's key. Run
            // the exact branch through the normal filtered projection, then
            // retain only ranking candidates. This is still candidate-first
            // at the join boundary and, crucially, preserves correctness for
            // shared multi-column states instead of falling through to a
            // surrogate that cannot match the CMS registration.
            if !lifted_outer_group_constraints(&context.spatial_filter, &context.grouping_labels)
                .is_empty()
            {
                let (branch_labels, branch_result) = self.execute_context(context, false, false)?;
                let QueryResult::Vector(branch_vector) = branch_result else {
                    return None;
                };
                let positions: Option<Vec<usize>> = candidate_labels
                    .labels
                    .iter()
                    .map(|wanted| {
                        branch_labels
                            .labels
                            .iter()
                            .position(|actual| actual == wanted)
                    })
                    .collect();
                let positions = positions?;
                for element in branch_vector.values {
                    let key: Option<Vec<String>> = positions
                        .iter()
                        .map(|&position| element.labels.labels.get(position).cloned())
                        .collect();
                    let key = key?;
                    if let Some(row) = rows.get_mut(&key) {
                        row[branch_index] = element.value;
                    } else {
                        let branch_passes_own_having = m
                            .having
                            .iter()
                            .find(|(alias, _, _)| alias == &aliases[branch_index])
                            .is_some_and(|(_, op, threshold)| match op.as_str() {
                                ">" => element.value > *threshold,
                                ">=" => element.value >= *threshold,
                                "<" => element.value < *threshold,
                                "<=" => element.value <= *threshold,
                                "=" => element.value == *threshold,
                                "!=" | "<>" => element.value != *threshold,
                                _ => false,
                            });
                        if rows.len() >= limit && !branch_passes_own_having {
                            continue;
                        }
                        // A ranking expression such as countIf(W) can have
                        // fewer than LIMIT positive keys. SQL still fills the
                        // result with zero-score groups from the full GROUP BY
                        // domain. Likewise, a composite HAVING query can have
                        // qualifying keys outside an already-full approximate
                        // ranking heap. Supplement from an exact sibling branch
                        // when the row either fills an undersized result or
                        // passes that branch's own HAVING predicate. Final
                        // multi-branch HAVING and ORDER BY still run below.
                        let mut branch_values = vec![0.0; surrogates.len()];
                        branch_values[branch_index] = element.value;
                        let candidate_key = KeyByLabelValues::new_with_labels(key.clone());
                        candidate_key_set.insert(candidate_key.clone());
                        candidate_keys.push(candidate_key);
                        rows.insert(key, branch_values);
                    }
                }
                continue;
            }
            let params = &context.store_plan.values_query;
            let mut projected: HashMap<KeyByLabelValues, f64> = HashMap::new();
            let mut consume = |timestamped: crate::stores::TimestampedBucketsMap| -> Option<()> {
                for panes in timestamped.values() {
                    for (_window, precompute) in panes {
                        let sum = precompute
                            .as_any()
                            .downcast_ref::<crate::precompute_operators::MultipleSumAccumulator>(
                        )?;
                        for key in &candidate_keys {
                            if let Some(value) = sum.sums.get(key) {
                                *projected.entry(key.clone()).or_default() += *value;
                            }
                        }
                    }
                }
                Some(())
            };
            if let Some(cover) = &context.store_plan.values_temporal_cover {
                for segment in cover {
                    consume(
                        self.store
                            .query_precomputed_output(
                                &params.metric,
                                segment.aggregation_id,
                                segment.start_ms,
                                segment.end_ms,
                            )
                            .ok()?,
                    )?;
                }
            } else {
                consume(self.execute_store_query(params).ok()?)?;
            }
            for (key, value) in projected {
                if candidate_key_set.contains(&key) {
                    if let Some(row) = rows.get_mut(&key.labels) {
                        row[branch_index] = value;
                    }
                }
            }
        }

        // BGP update operations are a disjoint A/W partition. For the common
        // `count(*) AS total, countIf(A), countIf(W)` composite, exact sibling
        // branches therefore provide the exact total for every joined key.
        // Prefer that reconstructed value over the CMS estimate so estimation
        // noise cannot change keys at the final top-k cutoff. This is semantic
        // reconstruction, not a query-id special case.
        let compact_expr = |expr: &str| {
            expr.to_ascii_lowercase()
                .chars()
                .filter(|character| !character.is_whitespace())
                .collect::<String>()
        };
        let ranking_is_count_all =
            compact_expr(&m.aggregate_exprs[ranking_index]).contains("count(*)");
        let count_if_operations: HashSet<char> = m
            .aggregate_exprs
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != ranking_index)
            .filter_map(|(_, expr)| {
                let compact = compact_expr(expr);
                if compact.contains("countif(operation='a')") {
                    Some('a')
                } else if compact.contains("countif(operation='w')") {
                    Some('w')
                } else {
                    None
                }
            })
            .collect();
        if ranking_is_count_all
            && count_if_operations == HashSet::from(['a', 'w'])
            && m.aggregate_exprs.len() == 3
        {
            for branch_values in rows.values_mut() {
                branch_values[ranking_index] = branch_values
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| *index != ranking_index)
                    .map(|(_, value)| *value)
                    .sum();
            }
        }

        let alias_positions: HashMap<&str, usize> = aliases
            .iter()
            .enumerate()
            .map(|(index, alias)| (alias.as_str(), index))
            .collect();
        let passes_having = |values: &[f64]| {
            m.having.iter().all(|(alias, op, threshold)| {
                let actual = alias_positions
                    .get(alias.as_str())
                    .and_then(|index| values.get(*index))
                    .copied()
                    .unwrap_or(0.0);
                match op.as_str() {
                    ">" => actual > *threshold,
                    ">=" => actual >= *threshold,
                    "<" => actual < *threshold,
                    "<=" => actual <= *threshold,
                    "=" => actual == *threshold,
                    "!=" | "<>" => actual != *threshold,
                    _ => true,
                }
            })
        };
        let last_index = aliases.len() - 1;
        let mut output_names = semantic_group_labels;
        output_names.extend(aliases.iter().take(last_index).cloned());
        let output_labels = KeyByLabelNames {
            labels: output_names,
        };
        let final_candidate_count = rows.len();
        let mut values = Vec::new();
        for (group, branch_values) in rows {
            if !passes_having(&branch_values) {
                continue;
            }
            let mut rendered: Vec<String> = semantic_positions
                .iter()
                .map(|&position| group.get(position).cloned())
                .collect::<Option<Vec<_>>>()?;
            rendered.extend(
                branch_values
                    .iter()
                    .take(last_index)
                    .map(ToString::to_string),
            );
            values.push(InstantVectorElement::new(
                KeyByLabelValues::new_with_labels(rendered),
                branch_values[last_index],
            ));
        }
        let qualifying_candidates = values.len();
        let post = SqlPostProcessing {
            aggregation_alias: aliases.last().cloned(),
            order_by,
            limit: Some(limit as u64),
            having: None,
        };
        let result = post.apply(&output_labels, QueryResult::vector(values, end_timestamp));
        info!(
            serving_path = "candidate-first-multi-aggregate",
            initial_candidate_count,
            candidate_count = final_candidate_count,
            qualifying_candidates,
            requested_limit = limit,
            "approximate composite top-k serving fast path"
        );
        Some((output_labels, result))
    }

    fn handle_multi_aggregate_sql(
        &self,
        query: &str,
        computed_group_by_alias: Option<&str>,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        let m = parse_multi_aggregate_query(query)?;

        warn!(
            "multi-aggregate handler matched query with {} aggregates",
            m.aggregate_exprs.len()
        );

        let surrogates = build_multi_aggregate_surrogates(&m);

        // At least one branch is non-numeric (ARGMAX/ARGMIN or
        // GROUPARRAY(DISTINCT ...)) - the "last aggregate becomes the
        // row's primary f64 value" design below has no numeric value to
        // promote in that case, so route to the dedicated all-labels
        // combiner instead. Existing all-numeric multi-aggregate queries
        // are unaffected: this check is false for every one of them, and
        // they keep taking the unchanged code path below.
        if m.aggregate_exprs
            .iter()
            .any(|e| Self::is_arg_agg_expr(e) || Self::is_group_array_distinct_expr(e))
        {
            return self.handle_multi_aggregate_all_labels_sql(
                &m,
                &surrogates,
                computed_group_by_alias,
                time,
            );
        }

        if let Some(result) = self.try_execute_candidate_first_multi_aggregate(
            &m,
            &surrogates,
            computed_group_by_alias,
            time,
        ) {
            return Some(result);
        }

        if let Some(result) = self.try_execute_fused_multiple_sum_multi_aggregate(
            &m,
            &surrogates,
            computed_group_by_alias,
            time,
        ) {
            return Some(result);
        }

        let mut per_aggregate: Vec<(KeyByLabelNames, InstantVector)> = Vec::new();
        for surrogate in &surrogates {
            // avg(...) has no first-class Statistic (it's always [Sum, Count]
            // under the hood - see try_execute_avg_branch's doc comment) and
            // can't go through the ordinary single-aggregate execution path
            // at all. Detect it here, per-branch, the same way ARGMAX/
            // groupArray(DISTINCT ...) are special-cased in
            // handle_multi_aggregate_all_labels_sql, so a query like
            // `avg(x), count(*)` still gets its avg branch as one ordinary
            // (labels, InstantVector) entry alongside the count branch.
            if surrogate.to_lowercase().contains("avg(") {
                let Some((output_labels, vector)) =
                    self.try_execute_avg_branch(surrogate, computed_group_by_alias, time)
                else {
                    warn!("multi-aggregate handler: failed to compute avg branch for surrogate");
                    return None;
                };
                per_aggregate.push((output_labels, vector));
                continue;
            }

            let Some((context, post)) = self
                .build_query_execution_context_sql_with_post_processing(
                    surrogate.clone(),
                    computed_group_by_alias,
                    time,
                )
            else {
                warn!("multi-aggregate handler: failed to build execution context for surrogate");
                return None;
            };
            if let Some((output_labels, result)) =
                self.execute_borrowed_multiple_sum(&context, &post)
            {
                let QueryResult::Vector(vector) = result else {
                    warn!("multi-aggregate handler: expected borrowed instant vector result");
                    return None;
                };
                per_aggregate.push((output_labels, vector));
                continue;
            }
            let Some((output_labels, result)) = self.execute_context(context, false, false) else {
                warn!("multi-aggregate handler: failed to execute context for surrogate");
                return None;
            };
            let result = post.apply(&output_labels, result);
            let QueryResult::Vector(vector) = result else {
                warn!("multi-aggregate handler: expected instant vector result");
                return None;
            };
            per_aggregate.push((output_labels, vector));
        }

        // Execution contexts may canonicalize group labels alphabetically,
        // while SQL result columns must follow the original GROUP BY order.
        // Normalize every branch to the same semantic key order before the
        // maps are joined.  This is essential for two-column keys such as
        // q027's (peer_ip, peer_asn): matching by positional values in the
        // canonical order silently swaps the rendered columns.
        let semantic_group_labels: Vec<String> = m
            .group_by_cols
            .iter()
            .map(|column| Self::alias_of(column).unwrap_or_else(|| column.trim().to_string()))
            .collect();
        for (labels, vector) in &mut per_aggregate {
            let positions: Option<Vec<usize>> = semantic_group_labels
                .iter()
                .map(|wanted| labels.labels.iter().position(|actual| actual == wanted))
                .collect();
            let Some(positions) = positions else {
                warn!("multi-aggregate handler: result key schema does not match GROUP BY schema");
                return None;
            };
            for element in &mut vector.values {
                let old = element.labels.labels.clone();
                let reordered: Option<Vec<String>> = positions
                    .iter()
                    .map(|&position| old.get(position).cloned())
                    .collect();
                let Some(reordered) = reordered else {
                    warn!(
                        "multi-aggregate handler: row key width {} does not match declared schema width {}",
                        old.len(),
                        labels.labels.len()
                    );
                    return None;
                };
                element.labels = KeyByLabelValues::new_with_labels(reordered);
            }
            *labels = KeyByLabelNames {
                labels: semantic_group_labels.clone(),
            };
        }

        // The HTTP renderer (format_success_response in clickhouse_http.rs)
        // always writes `output_labels` columns first and the
        // InstantVectorElement's numeric `value` field last. To reproduce
        // the original SELECT list's column order - group-by columns, then
        // every aggregate expression in its original position - the LAST
        // aggregate's value has to be the one that lands in `value`; every
        // earlier aggregate becomes an ordinary label column instead,
        // appended (in original order) right after the group-by columns.
        // Putting `aggregate_exprs[0]` in `value` here previously rendered
        // it *last* instead of first whenever there were 2+ extra aliases -
        // a silent column-order swap caught by q094's countIf pair.
        let last = per_aggregate.pop()?;
        let (_last_labels, last_vector) = last;
        let end_timestamp = last_vector.timestamp;

        // Every branch was normalized above to the original GROUP BY order.
        let group_label_names = semantic_group_labels;

        let extra_maps: Vec<(String, HashMap<Vec<String>, f64>)> = per_aggregate
            .iter()
            .zip(m.aggregate_exprs.iter())
            .map(|((_labels, vector), expression)| {
                (
                    expression.clone(),
                    vector
                        .values
                        .iter()
                        .map(|element| (element.labels.labels.clone(), element.value))
                        .collect(),
                )
            })
            .collect();

        let mut output_label_names = group_label_names;
        for expr in m.aggregate_exprs.iter().take(m.aggregate_exprs.len() - 1) {
            output_label_names.push(Self::alias_of(expr).unwrap_or_else(|| expr.clone()));
        }
        // Deliberately not KeyByLabelNames::new(...): that constructor sorts
        // alphabetically, but the values below are built in this exact
        // (group-columns-then-extra-aliases) order, not alphabetical order -
        // ORDER BY resolution (sort_and_truncate_instant_vector) looks a
        // column up by *position* in this list and indexes into the values
        // with that position, so the two must stay in lockstep.
        let output_labels = KeyByLabelNames {
            labels: output_label_names,
        };

        let mut values: Vec<InstantVectorElement> = last_vector
            .values
            .into_iter()
            .map(|element| {
                let mut label_values = element.labels.labels.clone();
                for (expression, map) in &extra_maps {
                    let v = map.get(&element.labels.labels).copied().unwrap_or(0.0);
                    let lower = expression.to_ascii_lowercase();
                    let rendered =
                        if lower.contains("min(timestamp)") || lower.contains("max(timestamp)") {
                            DateTime::<Utc>::from_timestamp_millis(v.round() as i64)
                                .map(|dt| dt.format("%Y-%m-%d %H:%M:%S").to_string())
                                .unwrap_or_else(|| v.to_string())
                        } else {
                            v.to_string()
                        };
                    label_values.push(rendered);
                }
                InstantVectorElement::new(
                    KeyByLabelValues::new_with_labels(label_values),
                    element.value,
                )
            })
            .collect();

        // Resolves one exposed alias's value for a single row - either the
        // last aggregate (element.value) or one of the earlier ones
        // (a label, by position in output_label_names). Shared by HAVING
        // filtering and the order_by_sum derived sort key below; both need
        // "look up any of this query's own aliases per row", which
        // SqlPostProcessing's generic aggregation_alias/label resolution
        // doesn't cover (it only knows about ONE alias, the primary value).
        let last_alias = Self::alias_of(&m.aggregate_exprs[m.aggregate_exprs.len() - 1]);
        let resolve_alias = |element: &InstantVectorElement, alias: &str| -> f64 {
            if last_alias.as_deref() == Some(alias) {
                element.value
            } else {
                output_labels
                    .labels
                    .iter()
                    .position(|l| l == alias)
                    .and_then(|pos| element.labels.labels.get(pos))
                    .and_then(|s| s.parse::<f64>().ok())
                    .unwrap_or(0.0)
            }
        };

        if !m.having.is_empty() {
            values.retain(|element| {
                m.having.iter().all(|(alias, op, threshold)| {
                    let actual = resolve_alias(element, alias);
                    match op.as_str() {
                        ">" => actual > *threshold,
                        ">=" => actual >= *threshold,
                        "<" => actual < *threshold,
                        "<=" => actual <= *threshold,
                        "=" => actual == *threshold,
                        "!=" | "<>" => actual != *threshold,
                        _ => true,
                    }
                })
            });
        }

        warn!("multi-aggregate handler: produced {} rows", values.len());

        let (mut order_by, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
        if let Some((alias1, alias2, descending)) = &m.order_by_sum {
            values.sort_by(|a, b| {
                let av = resolve_alias(a, alias1) + resolve_alias(a, alias2);
                let bv = resolve_alias(b, alias1) + resolve_alias(b, alias2);
                let ord = av.partial_cmp(&bv).unwrap_or(std::cmp::Ordering::Equal);
                if *descending {
                    ord.reverse()
                } else {
                    ord
                }
            });
            // Already sorted above - SqlPostProcessing's generic order_by
            // resolution can't express a summed-alias key, so don't hand it
            // one; it still applies LIMIT below.
            order_by.clear();
        }
        let post = SqlPostProcessing {
            aggregation_alias: last_alias,
            order_by,
            limit,
            having: None,
        };
        let result = post.apply(&output_labels, QueryResult::vector(values, end_timestamp));

        Some((output_labels, result))
    }

    /// True when `expr` is an ARGMAX/ARGMIN aggregate expression - one of
    /// two non-numeric multi-aggregate branch shapes (see
    /// `handle_multi_aggregate_all_labels_sql`'s doc comment; the other is
    /// `is_group_array_distinct_expr`).
    fn is_arg_agg_expr(expr: &str) -> bool {
        let upper = expr.to_uppercase();
        upper.contains("ARGMAX(") || upper.contains("ARGMIN(")
    }

    /// True when `expr` is a `groupArray(DISTINCT ...)` aggregate
    /// expression - the other non-numeric multi-aggregate branch shape
    /// (see `is_arg_agg_expr`).
    fn is_group_array_distinct_expr(expr: &str) -> bool {
        let upper = expr.to_uppercase();
        upper.contains("GROUPARRAY(") && upper.contains("DISTINCT")
    }

    /// Routed to from `handle_multi_aggregate_sql` when at least one
    /// aggregate expression is non-numeric (ARGMAX/ARGMIN or
    /// GROUPARRAY(DISTINCT ...)). Unlike the numeric path - which promotes
    /// the last aggregate's f64 `value` and demotes every earlier one to a
    /// label column - there is no numeric value left to promote once any
    /// branch is string-valued, so EVERY branch's result becomes a
    /// trailing label column instead, mirroring
    /// `handle_select_distinct_sql`'s labels-only rendering
    /// (`vector_without_value`/`has_value: false`). Numeric branches are
    /// stringified via `.to_string()` so all columns line up as strings.
    fn handle_multi_aggregate_all_labels_sql(
        &self,
        m: &MultiAggregateMatch,
        surrogates: &[String],
        computed_group_by_alias: Option<&str>,
        time: f64,
    ) -> Option<(KeyByLabelNames, QueryResult)> {
        if let Some(result) = self.try_execute_fused_exact_set_topk(m, surrogates, time) {
            return Some(result);
        }
        // q139 asks for argMax(value, timestamp) and max(timestamp) for the
        // same key. MultipleArg already stores both the winning value and its
        // comparison timestamp, so reading a second MultipleMinMax state is
        // redundant at serving time. Reuse the timestamp from the exact
        // argMax state. This keeps exact-latest semantics while halving the
        // state reads for the tile and avoids constructing a join result.
        if m.aggregate_exprs.len() == 2
            && surrogates.len() == 2
            && Self::is_arg_agg_expr(&m.aggregate_exprs[0])
        {
            let rewritten = self.rewrite_recognized_pattern(&surrogates[0]);
            if let Some(arg_shape) = parse_arg_agg_query(&rewritten) {
                let expected_extremum = if arg_shape.is_max { "max(" } else { "min(" };
                let second_normalized = m.aggregate_exprs[1]
                    .to_ascii_lowercase()
                    .replace(char::is_whitespace, "");
                let expected_prefix = format!(
                    "{}{})",
                    expected_extremum,
                    arg_shape.cmp_col.to_ascii_lowercase()
                );
                if second_normalized.starts_with(&expected_prefix) {
                    let (order_by, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
                    let bounded = limit.and_then(|value| usize::try_from(value).ok());
                    let ordered_group_limit = m.group_by_cols.len() == 1
                        && order_by.len() == 1
                        && order_by[0].ascending
                        && order_by[0].column == m.group_by_cols[0];
                    let (arg_match, rows, end_timestamp) = self.try_execute_arg_agg_branch(
                        &rewritten,
                        time,
                        bounded,
                        ordered_group_limit,
                    )?;
                    let first_alias = Self::alias_of(&m.aggregate_exprs[0])?;
                    let second_alias = Self::alias_of(&m.aggregate_exprs[1])?;
                    let output_labels = KeyByLabelNames::new(vec![
                        arg_match.group_by_col,
                        first_alias,
                        second_alias,
                    ]);
                    let values = rows
                        .into_iter()
                        .map(|(mut labels, (timestamp, arg_value))| {
                            labels.push(arg_value);
                            labels.push(timestamp.to_string());
                            InstantVectorElement::new(
                                KeyByLabelValues::new_with_labels(labels),
                                0.0,
                            )
                        })
                        .collect();
                    let post = SqlPostProcessing {
                        aggregation_alias: None,
                        order_by,
                        limit,
                        having: None,
                    };
                    let result = post.apply(
                        &output_labels,
                        QueryResult::vector_without_value(values, end_timestamp),
                    );
                    info!(
                        serving_path = "fused-arg-extremum-with-timestamp",
                        rows_materialized = bounded.unwrap_or(0),
                        state_reads = 1,
                        "reused MultipleArg comparison timestamp"
                    );
                    return Some((output_labels, result));
                }
            }
        }
        let mut group_label_names: Option<Vec<String>> = None;
        let mut end_timestamp: u64 = 0;
        let (final_order_by, final_limit) = parse_order_by_and_limit(&m.order_by_and_limit);
        // With no ORDER BY or HAVING, LIMIT permits any matching rows.  Use
        // the first branch as a bounded key anchor and project later branches
        // only for those keys.  This is particularly important for a string
        // arg-extremum joined with a numeric min/max: both maintained states
        // can be read without materializing their million-key populations.
        let bounded_unordered_limit = if final_order_by.is_empty() && m.having.is_empty() {
            final_limit.and_then(|n| usize::try_from(n).ok())
        } else {
            None
        };
        // ORDER BY the sole GROUP BY key ASC LIMIT n can also be bounded
        // before branch execution. Keep only the lexicographically smallest
        // n keys from the first branch, then project later aggregates for
        // those keys. q139 uses this shape; materializing every prefix before
        // sorting made a 200-row dashboard tile scan and clone the full map.
        let ordered_group_limit = if m.having.is_empty()
            && m.group_by_cols.len() == 1
            && final_order_by.len() == 1
            && final_order_by[0].ascending
            && final_order_by[0].column == m.group_by_cols[0]
        {
            final_limit.and_then(|n| usize::try_from(n).ok())
        } else {
            None
        };
        let mut anchored_keys: Option<HashSet<Vec<String>>> = None;
        // One HashMap<group-key, stringified-branch-value> per aggregate
        // expression, in the same order as m.aggregate_exprs/surrogates.
        let mut branch_maps: Vec<HashMap<Vec<String>, String>> = Vec::new();

        for (expr, surrogate) in m.aggregate_exprs.iter().zip(surrogates.iter()) {
            if Self::is_arg_agg_expr(expr) {
                // try_execute_arg_agg_branch expects an already-rewritten
                // query (FROM pointing at the derived arg table) - the
                // standalone handle_arg_agg_sql gets that for free from
                // handle_query_sql's top-level rewrite_recognized_pattern
                // call before it ever sees the query, but a freshly built
                // surrogate here has not been through that yet.
                let rewritten = self.rewrite_recognized_pattern(surrogate);
                let limit_hint = if branch_maps.is_empty() {
                    bounded_unordered_limit.or(ordered_group_limit)
                } else {
                    None
                };
                let (arg_match, timestamped_values, ts) = self.try_execute_arg_agg_branch(
                    &rewritten,
                    time,
                    limit_hint,
                    ordered_group_limit.is_some(),
                )?;
                let values = timestamped_values
                    .into_iter()
                    .map(|(key, (_timestamp, value))| (key, value))
                    .collect::<HashMap<_, _>>();
                if group_label_names.is_none() {
                    group_label_names = Some(vec![arg_match.group_by_col.clone()]);
                }
                end_timestamp = end_timestamp.max(ts);
                if anchored_keys.is_none()
                    && (bounded_unordered_limit.is_some() || ordered_group_limit.is_some())
                {
                    anchored_keys = Some(values.keys().cloned().collect());
                }
                branch_maps.push(values);
            } else if Self::is_group_array_distinct_expr(expr) {
                // No FROM-clause rewrite needed first - unlike the arg-agg
                // branch above, this mechanism registers directly against
                // the query's own real table (see
                // try_execute_group_array_distinct_branch's doc comment).
                let (gad_match, values, ts) =
                    self.try_execute_group_array_distinct_branch(surrogate, time)?;
                if group_label_names.is_none() {
                    group_label_names = Some(gad_match.group_by.clone().into_iter().collect());
                }
                end_timestamp = end_timestamp.max(ts);
                branch_maps.push(values);
            } else {
                let (context, post) = self.build_query_execution_context_sql_with_post_processing(
                    surrogate.clone(),
                    computed_group_by_alias,
                    time,
                )?;
                if let Some(keys) = anchored_keys.as_ref() {
                    if context.agg_info.aggregation_type_for_value
                        == AggregationType::MultipleMinMax
                    {
                        let mut projected = HashMap::with_capacity(keys.len());
                        let mut incompatible = false;
                        let mut visitor =
                            |_outer_key: &Option<KeyByLabelValues>,
                             accumulator: &dyn crate::AggregateCore| {
                                let Some(minmax) = accumulator
                                    .as_any()
                                    .downcast_ref::<MultipleMinMaxAccumulator>()
                                else {
                                    incompatible = true;
                                    return;
                                };
                                for (key, value) in &minmax.values {
                                    if keys.contains(&key.labels) {
                                        projected.insert(key.labels.clone(), value.to_string());
                                    }
                                }
                            };
                        let params = &context.store_plan.values_query;
                        if let Ok(Some(stats)) = self.store.visit_single_pane(
                            &params.metric,
                            params.aggregation_id,
                            params.start_timestamp,
                            params.end_timestamp,
                            &mut visitor,
                        ) {
                            if !incompatible {
                                if group_label_names.is_none() {
                                    group_label_names =
                                        Some(context.metadata.query_output_labels.labels.clone());
                                }
                                end_timestamp = end_timestamp.max(context.query_time);
                                debug!(
                                    groups_visited = stats.groups_visited,
                                    keys_projected = projected.len(),
                                    accumulator_deep_clones = 0,
                                    "borrowed MultipleMinMax bounded projection fast path"
                                );
                                branch_maps.push(projected);
                                continue;
                            }
                        }

                        // Across multiple panes, probe only the bounded
                        // anchor keys and merge their numeric extrema.  This
                        // avoids cloning and merging the full million-key
                        // accumulator merely to join at most LIMIT rows.
                        if let Ok(timestamped) = self.execute_store_query(params) {
                            let mut scalar: HashMap<Vec<String>, f64> = HashMap::new();
                            let mut subtype: Option<String> = None;
                            let mut compatible = true;
                            'buckets: for buckets in timestamped.values() {
                                for (_window, precompute) in buckets {
                                    let Some(minmax) = precompute
                                        .as_any()
                                        .downcast_ref::<MultipleMinMaxAccumulator>()
                                    else {
                                        compatible = false;
                                        break 'buckets;
                                    };
                                    if subtype
                                        .as_deref()
                                        .is_some_and(|seen| seen != minmax.sub_type)
                                    {
                                        compatible = false;
                                        break 'buckets;
                                    }
                                    subtype = Some(minmax.sub_type.clone());
                                    for key in keys {
                                        let lookup = KeyByLabelValues::new_with_labels(key.clone());
                                        let Some(value) = minmax.values.get(&lookup) else {
                                            continue;
                                        };
                                        scalar
                                            .entry(key.clone())
                                            .and_modify(|current| {
                                                if minmax.sub_type == "min" {
                                                    *current = current.min(*value);
                                                } else {
                                                    *current = current.max(*value);
                                                }
                                            })
                                            .or_insert(*value);
                                    }
                                }
                            }
                            if compatible {
                                let projected = scalar
                                    .into_iter()
                                    .map(|(key, value)| (key, value.to_string()))
                                    .collect::<HashMap<_, _>>();
                                if group_label_names.is_none() {
                                    group_label_names =
                                        Some(context.metadata.query_output_labels.labels.clone());
                                }
                                end_timestamp = end_timestamp.max(context.query_time);
                                debug!(
                                    keys_projected = projected.len(),
                                    accumulator_deep_clones = 0,
                                    "scalar multi-pane MultipleMinMax bounded projection fast path"
                                );
                                branch_maps.push(projected);
                                continue;
                            }
                        }
                    }
                }
                let (output_labels, result) = self.execute_context(context, false, false)?;
                let result = post.apply(&output_labels, result);
                let QueryResult::Vector(vector) = result else {
                    warn!("multi-aggregate all-labels handler: expected instant vector result");
                    return None;
                };
                if group_label_names.is_none() {
                    group_label_names = Some(output_labels.labels.clone());
                }
                end_timestamp = end_timestamp.max(vector.timestamp);
                let map: HashMap<Vec<String>, String> = vector
                    .values
                    .into_iter()
                    .map(|element| (element.labels.labels.clone(), element.value.to_string()))
                    .collect();
                branch_maps.push(map);
            }
        }

        let group_label_names = group_label_names?;

        // Union of group keys across every branch, preserving first-seen
        // order - a key one branch's own filter excluded still needs a row
        // if any other branch produced it, matching the numeric path's
        // `unwrap_or(0.0)` default-fill behavior instead of silently
        // dropping the row.
        let mut all_keys: Vec<Vec<String>> = Vec::new();
        if let Some(keys) = anchored_keys {
            all_keys.extend(keys);
        } else {
            let mut seen: HashSet<Vec<String>> = HashSet::new();
            for map in &branch_maps {
                for key in map.keys() {
                    if seen.insert(key.clone()) {
                        all_keys.push(key.clone());
                    }
                }
            }
        }

        let mut output_label_names = group_label_names;
        for expr in &m.aggregate_exprs {
            output_label_names.push(Self::alias_of(expr).unwrap_or_else(|| expr.clone()));
        }
        let output_labels = KeyByLabelNames {
            labels: output_label_names,
        };

        let mut values: Vec<InstantVectorElement> = all_keys
            .into_iter()
            .map(|key| {
                let mut label_values = key.clone();
                for map in &branch_maps {
                    label_values.push(map.get(&key).cloned().unwrap_or_default());
                }
                InstantVectorElement::new(KeyByLabelValues::new_with_labels(label_values), 0.0)
            })
            .collect();

        // Same by-position alias lookup as the numeric path's resolve_alias,
        // minus the "last aggregate is the live f64 value" special case -
        // every alias here is a label column, so HAVING (always a numeric
        // comparison) parses the label text back to f64.
        let resolve_alias = |element: &InstantVectorElement, alias: &str| -> f64 {
            output_labels
                .labels
                .iter()
                .position(|l| l == alias)
                .and_then(|pos| element.labels.labels.get(pos))
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.0)
        };

        if !m.having.is_empty() {
            values.retain(|element| {
                m.having.iter().all(|(alias, op, threshold)| {
                    let actual = resolve_alias(element, alias);
                    match op.as_str() {
                        ">" => actual > *threshold,
                        ">=" => actual >= *threshold,
                        "<" => actual < *threshold,
                        "<=" => actual <= *threshold,
                        "=" => actual == *threshold,
                        "!=" | "<>" => actual != *threshold,
                        _ => true,
                    }
                })
            });
        }

        let post = SqlPostProcessing {
            aggregation_alias: None,
            order_by: final_order_by,
            limit: final_limit,
            having: None,
        };
        let result = post.apply(
            &output_labels,
            QueryResult::vector_without_value(values, end_timestamp),
        );

        Some((output_labels, result))
    }

    /// Internal: parses + plans a SQL query and returns both the execution
    /// context (shared with PromQL/Elastic engines) and the SQL-only
    /// post-processing rules (ORDER BY / LIMIT / alias resolution).
    /// `computed_group_by_alias`: set when the ORIGINAL query (before any
    /// rewriting, all the way back at `handle_query_sql`'s entry) matched a
    /// computed-GROUP-BY shape (e.g. `SELECT toDate(timestamp) AS day,
    /// count(*) ... GROUP BY day`) - see `SQLSchema::with_extra_metadata_column`'s
    /// doc comment for why this needs to widen schema validation below.
    /// Callers must detect this on the RAW query text themselves and pass it
    /// through: by the time any rewrite (including this function's own
    /// `rewrite_recognized_pattern` call just below) has run once, the
    /// computed expression is already gone - replaced by the bare alias -
    /// so re-detecting the shape from an already-rewritten string (what an
    /// earlier version of this fix tried, from inside this function) never
    /// matches. `handle_query_sql` rewrites its own `query` before dispatching
    /// to every handler, including the multi-aggregate path, which calls
    /// this function once per sub-aggregate surrogate - so every caller of
    /// this function only ever sees an already-rewritten string too, and the
    /// detection genuinely has to happen at the top of the call chain, once,
    /// on text none of them have touched yet.
    fn build_query_execution_context_sql_with_post_processing(
        &self,
        query: String,
        computed_group_by_alias: Option<&str>,
        time: f64,
    ) -> Option<(QueryExecutionContext, SqlPostProcessing)> {
        let query = self.rewrite_recognized_pattern_fixpoint(&query);
        // Get SQL schema from inference config
        let schema = match &self.inference_config.read().unwrap().schema {
            SchemaConfig::SQL(sql_schema) => sql_schema.clone(),
            SchemaConfig::PromQL(_) => {
                warn!("SQL query requested but config has PromQL schema");
                return None;
            }
            &SchemaConfig::ElasticQueryDSL(_) => todo!(),
            SchemaConfig::ElasticSQL(sql_schema) => sql_schema.clone(),
        };

        // Widen the schema copy used for THIS query's validation only, or
        // `flatten_query_info` rejects the rewritten query with
        // `InvalidAggregationLabel` despite it being fully supported.
        let schema = match computed_group_by_alias {
            Some(alias) => schema.with_extra_metadata_column(alias),
            None => schema,
        };

        let statements = match parser::parse_sql(&GenericDialect {}, query.as_str()) {
            Ok(statements) => statements,
            Err(e) => {
                debug!(
                    "Could not parse query after rewrite_recognized_pattern: {} (query: {})",
                    e, query
                );
                return None;
            }
        };
        let query_data = SQLPatternParser::new(&schema, time).parse_query(&statements);

        let query_data = match query_data {
            Some(data) => data,
            None => {
                debug!("Could not parse query");
                return None;
            }
        };

        // SQLPatternMatcher (sql_utilities, out of scope for this rename) divides a
        // seconds-denominated SQL query duration by this value — convert back to seconds.
        let matcher =
            SQLPatternMatcher::new(schema, self.data_ingestion_interval_ms as f64 / 1000.0);
        let match_result = matcher.query_info_to_pattern(&query_data);

        debug!("Match result: {:?}", match_result);
        debug!("Validity: {}", match_result.is_valid());

        if !match_result.is_valid() {
            return None;
        }

        // ORDER BY / LIMIT / aggregate alias are presentational and SQL-specific.
        // They live alongside the (engine-shared) `QueryExecutionContext` rather than
        // inside it. Built once here from the parsed `query_data` and returned with
        // every successful path below.
        let post = SqlPostProcessing::from_query_data(&query_data);

        // Every valid (non-nested) SQL query is handled uniformly by
        // `build_spatiotemporal_context`, regardless of duration or GROUP BY
        // shape. An unmatched query (e.g. no time column) leaves `match_result`
        // empty, so `outer_data()` inside `build_spatiotemporal_context`
        // returns `None` and this propagates via `?` — no separate check needed.
        let query_time = Self::convert_query_time_to_data_time(
            query_data.time_info.get_start() + query_data.time_info.get_duration(),
        );
        let ctx = self.build_spatiotemporal_context(&match_result, query_time, &query_data)?;
        Some((ctx, post))
    }

    /// Shared context-building tail for both SQL context builders.
    ///
    /// Called by `build_query_execution_context_sql` and `build_spatiotemporal_context`
    /// after labels, statistic, metadata, timestamps, and `agg_info` are resolved.
    /// Builds the query plan, derives grouping/aggregated labels, and returns the
    /// final `QueryExecutionContext`.
    #[allow(clippy::too_many_arguments)]
    fn build_sql_execution_context_tail(
        &self,
        metric: &str,
        timestamps: &QueryTimestamps,
        metadata: QueryMetadata,
        agg_info: AggregationIdInfo,
        spatial_filter: String,
        query_time: u64,
    ) -> Option<QueryExecutionContext> {
        let (query_plan, do_merge) = self
            .create_store_query_plan(metric, timestamps, &agg_info)
            .map_err(|e| {
                warn!("Failed to create store query plan: {}", e);
                e
            })
            .ok()?;

        let sc = self.streaming_config.read().unwrap().clone();
        let grouping_labels = sc
            .get_aggregation_config(agg_info.aggregation_id_for_value)
            .map(|config| config.grouping_labels.clone())
            .unwrap_or_else(|| metadata.query_output_labels.clone());

        let aggregated_labels = sc
            .get_aggregation_config(agg_info.aggregation_id_for_key)
            .map(|config| config.aggregated_labels.clone())
            .unwrap_or_else(KeyByLabelNames::empty);

        Some(QueryExecutionContext {
            metric: metric.to_string(),
            metadata,
            store_plan: query_plan,
            agg_info,
            do_merge,
            spatial_filter,
            query_time,
            grouping_labels,
            aggregated_labels,
        })
    }

    /// Build execution context for SpatioTemporal queries.
    /// These queries span multiple scrape intervals but GROUP BY a subset of labels.
    fn build_spatiotemporal_context(
        &self,
        match_result: &SQLQuery,
        query_time: u64,
        query_data: &SQLQueryData,
    ) -> Option<QueryExecutionContext> {
        // Output labels are the GROUP BY columns (subset of all labels)
        let query_output_labels = KeyByLabelNames::new(
            match_result
                .outer_data()?
                .labels
                .clone()
                .into_iter()
                .collect(),
        );

        // Get the statistic from the aggregation
        let statistic_name = match_result
            .outer_data()?
            .aggregation_info
            .get_name()
            .to_lowercase();

        // SpatioTemporal queries are a single (non-nested) SELECT layer, same
        // shape `detect_sql_topk` expects, so top-k detection applies directly.
        let topk = detect_sql_topk(query_data);
        if topk.is_some_and(|t| t.weighting == TopkWeighting::Sum) {
            warn!(
                "SUM top-k assumes non-negative values; results are undefined for columns with negative entries"
            );
        }
        let statistic_to_compute = if topk.is_some() {
            Statistic::Topk
        } else {
            Self::parse_single_statistic(&statistic_name)?
        };

        let mut query_kwargs = self
            .build_query_kwargs_sql(&statistic_to_compute, match_result)
            .map_err(|e| {
                warn!("{}", e);
                e
            })
            .ok()?;
        if let Some(topk) = topk {
            query_kwargs.insert("k".to_string(), topk.k.to_string());
        }

        let metadata = QueryMetadata {
            query_output_labels: query_output_labels.clone(),
            statistic_to_compute,
            query_kwargs: query_kwargs.clone(),
        };

        // Calculate timestamps
        let end_timestamp = self.align_end_timestamp_sql(query_time);
        let duration_ms =
            (match_result.outer_data()?.time_info.get_duration() * 1000.0).round() as u64;
        let start_timestamp = end_timestamp - duration_ms;

        let timestamps = QueryTimestamps {
            start_timestamp,
            end_timestamp,
        };

        let requirements = self.build_query_requirements_sql(
            match_result,
            topk,
            query_data.spatial_filter.as_deref(),
        );

        // Resolve aggregation: try pre-configured query_configs first, fall back to capability matching.
        let query_config = self.find_query_config_sql(query_data).or_else(|| {
            let recovered = self.find_query_config_for_requirements(
                &requirements,
                query_data.spatial_filter.as_deref(),
            );
            if recovered.is_some() {
                warn!(
                    "Recovered planner query config by semantic requirements after structural SQL match failed"
                );
            }
            recovered
        });
        let agg_info: AggregationIdInfo = if let Some(config) = query_config {
            self.get_sql_aggregation_id_info_from_query_config(
                &config,
                &requirements,
                query_data.spatial_filter.as_deref(),
            )
            .map_err(|e| {
                warn!("{}", e);
                e
            })
            .ok()?
        } else {
            warn!(
                    "No query_config entry for SQL spatio-temporal query. Attempting capability-based matching."
                );
            self.streaming_config
                .read()
                .unwrap()
                .clone()
                .find_compatible_aggregation(&requirements)?
        };
        let metric = &match_result.outer_data()?.metric;

        self.build_sql_execution_context_tail(
            metric,
            &timestamps,
            metadata,
            agg_info,
            query_data.spatial_filter.clone().unwrap_or_default(),
            query_time,
        )
    }
}

#[cfg(test)]
mod detect_topk_tests {
    use sql_utilities::ast_matching::{detect_sql_topk, SQLPatternParser, SqlTopk, TopkWeighting};
    use sql_utilities::sqlhelper::{
        AggregationInfo, OrderByItem, SQLQueryData, SQLSchema, Table, TimeInfo,
    };
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;
    use std::collections::HashSet;

    /// Parse a SQL string into `SQLQueryData` against a netflow-shaped schema.
    /// Returns `None` if the parser rejects the query (e.g. unsupported ORDER BY).
    fn parse(sql: &str) -> Option<sql_utilities::sqlhelper::SQLQueryData> {
        let value_cols: HashSet<String> = ["pkt_len"].iter().map(|s| s.to_string()).collect();
        let labels: HashSet<String> = ["srcip", "dstip", "proto"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let table = Table::new(
            "netflow_table".to_string(),
            "time".to_string(),
            value_cols,
            labels,
        );
        let schema = SQLSchema::new(vec![table]);
        let statements = Parser::parse_sql(&GenericDialect {}, sql).ok()?;
        SQLPatternParser::new(&schema, 0.0).parse_query(&statements)
    }

    const WINDOW: &str =
        "WHERE time BETWEEN DATEADD(s, -1, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10'";

    #[test]
    fn count_order_by_alias_desc_limit_is_topk() {
        let sql = format!(
            "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table {WINDOW} \
             GROUP BY srcip ORDER BY transfer_events DESC LIMIT 10"
        );
        let qd = parse(&sql).expect("valid topk query should parse");
        assert_eq!(
            detect_sql_topk(&qd),
            Some(SqlTopk {
                k: 10,
                weighting: TopkWeighting::Count,
            }),
            "COUNT top-k must use unit (count_events) weighting",
        );
    }

    #[test]
    fn sum_order_by_alias_desc_limit_is_topk() {
        let sql = format!(
            "SELECT srcip, SUM(pkt_len) AS total FROM netflow_table {WINDOW} \
             GROUP BY srcip ORDER BY total DESC LIMIT 10"
        );
        let qd = parse(&sql).expect("valid sum top-k query should parse");
        let detected = detect_sql_topk(&qd).expect("SUM ORDER BY DESC LIMIT is top-k");
        assert_eq!(detected.k, 10);
        assert_eq!(
            detected.weighting,
            TopkWeighting::Sum,
            "SUM top-k must use value (count_events=false) weighting",
        );
        assert!(
            !detected.count_events(),
            "SUM top-k maps to a count_events: false sketch",
        );
    }

    #[test]
    fn alias_case_mismatch_still_detects_topk() {
        // The parser path can normalize/canonicalize identifiers; verify directly on
        // SQLQueryData that alias matching in detect_sql_topk is case-insensitive.
        let qd = SQLQueryData {
            aggregation_info: AggregationInfo::new(
                "COUNT".to_string(),
                "pkt_len".to_string(),
                vec![],
            ),
            aggregation_alias: Some("transfer_events".to_string()),
            metric: "netflow_table".to_string(),
            spatial_filter: None,
            labels: HashSet::from(["srcip".to_string()]),
            time_info: TimeInfo::new("time".to_string(), 0.0, 1.0),
            subquery: None,
            order_by: vec![OrderByItem {
                column: "TRANSFER_EVENTS".to_string(),
                ascending: false,
            }],
            limit: Some(10),
            having: None,
        };
        assert_eq!(
            detect_sql_topk(&qd),
            Some(SqlTopk {
                k: 10,
                weighting: TopkWeighting::Count,
            }),
        );
    }

    #[test]
    fn zero_limit_is_not_topk() {
        let sql = format!(
            "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table {WINDOW} \
             GROUP BY srcip ORDER BY transfer_events DESC LIMIT 0"
        );
        let qd = parse(&sql).expect("query should parse");
        assert_eq!(detect_sql_topk(&qd), None, "LIMIT 0 is not top-k");
    }

    #[test]
    fn missing_limit_is_not_topk() {
        let sql = format!(
            "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table {WINDOW} \
             GROUP BY srcip ORDER BY transfer_events DESC"
        );
        let qd = parse(&sql).expect("query should parse");
        assert_eq!(detect_sql_topk(&qd), None, "no LIMIT ⇒ not top-k");
    }

    #[test]
    fn ascending_order_is_not_topk() {
        let sql = format!(
            "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table {WINDOW} \
             GROUP BY srcip ORDER BY transfer_events ASC LIMIT 10"
        );
        let qd = parse(&sql).expect("query should parse");
        assert_eq!(
            detect_sql_topk(&qd),
            None,
            "ASC ordering is bottom-k, not top-k"
        );
    }

    #[test]
    fn no_order_by_is_not_topk() {
        let sql = format!(
            "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table {WINDOW} \
             GROUP BY srcip LIMIT 10"
        );
        let qd = parse(&sql).expect("query should parse");
        assert_eq!(
            detect_sql_topk(&qd),
            None,
            "LIMIT without ORDER BY is not top-k"
        );
    }

    #[test]
    fn min_aggregate_is_not_topk() {
        // Only the additive sketch-friendly aggregates (COUNT/SUM) are top-k;
        // MIN/MAX/quantile cannot be served by CountMinSketchWithHeap.
        let sql = format!(
            "SELECT srcip, MIN(pkt_len) AS smallest FROM netflow_table {WINDOW} \
             GROUP BY srcip ORDER BY smallest DESC LIMIT 10"
        );
        let qd = parse(&sql).expect("query should parse");
        assert_eq!(
            detect_sql_topk(&qd),
            None,
            "only COUNT/SUM map to CMS-with-heap top-k"
        );
    }

    #[test]
    fn order_by_group_key_is_not_topk() {
        // Ordering by the group-by key (not the count) is a plain sorted listing.
        let sql = format!(
            "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table {WINDOW} \
             GROUP BY srcip ORDER BY srcip DESC LIMIT 10"
        );
        let qd = parse(&sql).expect("query should parse");
        assert_eq!(detect_sql_topk(&qd), None);
    }

    #[test]
    fn nested_outer_layer_would_match_detect_sql_topk() {
        // Spatial-over-temporal: ORDER BY / LIMIT sit on the outer SELECT, so the
        // parsed top-level `query_data` looks like SUM top-k even though the temporal
        // aggregate is in the subquery. The engine must not promote this to Topk.
        let sql = format!(
            "SELECT srcip, SUM(bytes) AS rollup FROM ( \
               SELECT srcip, dstip, SUM(pkt_len) AS bytes FROM netflow_table {WINDOW} \
               GROUP BY srcip, dstip \
             ) sub GROUP BY srcip ORDER BY rollup DESC LIMIT 10"
        );
        let qd = parse(&sql).expect("nested query should parse");
        assert!(
            detect_sql_topk(&qd).is_some(),
            "outer SELECT alone matches the top-k shape — this is why nested queries must be \
             rejected (NestedQueryUnsupported) before topk detection ever runs on them",
        );
    }
}

#[cfg(test)]
mod sort_and_truncate_tests {
    use super::sort_and_truncate_instant_vector;
    use super::SqlPostProcessing;
    use crate::data_model::KeyByLabelValues;
    use crate::engines::query_result::{InstantVector, InstantVectorElement, QueryResult};
    use promql_utilities::data_model::KeyByLabelNames;
    use sql_utilities::sqlhelper::OrderByItem;

    fn elem(labels: &[&str], value: f64) -> InstantVectorElement {
        InstantVectorElement {
            labels: KeyByLabelValues::new_with_labels(
                labels.iter().map(|s| s.to_string()).collect(),
            ),
            value,
        }
    }

    fn label_names(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn no_orderby_no_limit_returns_unchanged() {
        let input = vec![elem(&["a"], 1.0), elem(&["b"], 2.0)];
        let result =
            sort_and_truncate_instant_vector(input.clone(), &label_names(&["L"]), None, &[], None);
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].labels.labels, input[0].labels.labels);
        assert_eq!(result[1].labels.labels, input[1].labels.labels);
    }

    #[test]
    fn order_by_aggregate_desc_with_limit() {
        // Mirrors the user's netflow query shape: ORDER BY <agg alias> DESC LIMIT N.
        // Build 5 rows with values 1..=5 and assert top-3 in descending order.
        let input = vec![
            elem(&["a"], 1.0),
            elem(&["b"], 5.0),
            elem(&["c"], 3.0),
            elem(&["d"], 2.0),
            elem(&["e"], 4.0),
        ];
        let order_by = vec![OrderByItem {
            column: "p99".to_string(),
            ascending: false,
        }];
        let result = sort_and_truncate_instant_vector(
            input,
            &label_names(&["L"]),
            Some("p99"),
            &order_by,
            Some(3),
        );
        assert_eq!(result.len(), 3);
        let values: Vec<f64> = result.iter().map(|e| e.value).collect();
        assert_eq!(values, vec![5.0, 4.0, 3.0]);
    }

    #[test]
    fn order_by_label_ascending_default() {
        // ORDER BY <group-by column> with no ASC/DESC defaults to ascending.
        let input = vec![elem(&["c"], 1.0), elem(&["a"], 2.0), elem(&["b"], 3.0)];
        let order_by = vec![OrderByItem {
            column: "L".to_string(),
            ascending: true,
        }];
        let result =
            sort_and_truncate_instant_vector(input, &label_names(&["L"]), None, &order_by, None);
        let labels: Vec<&str> = result.iter().map(|e| e.labels.labels[0].as_str()).collect();
        assert_eq!(labels, vec!["a", "b", "c"]);
    }

    #[test]
    fn order_by_multi_key_uses_secondary_for_ties() {
        // Primary: L1 ASC. Secondary: value DESC. Tied L1 values should be
        // broken by descending value. labels are [L1, L2] alphabetical ⇒ index 0 = L1.
        let input = vec![
            elem(&["x", "i"], 1.0),
            elem(&["x", "j"], 5.0),
            elem(&["a", "k"], 3.0),
            elem(&["a", "l"], 7.0),
        ];
        let order_by = vec![
            OrderByItem {
                column: "L1".to_string(),
                ascending: true,
            },
            OrderByItem {
                column: "p99".to_string(),
                ascending: false,
            },
        ];
        let result = sort_and_truncate_instant_vector(
            input,
            &label_names(&["L1", "L2"]),
            Some("p99"),
            &order_by,
            None,
        );
        let expected: Vec<(&str, f64)> = vec![("a", 7.0), ("a", 3.0), ("x", 5.0), ("x", 1.0)];
        let actual: Vec<(&str, f64)> = result
            .iter()
            .map(|e| (e.labels.labels[0].as_str(), e.value))
            .collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn limit_only_no_orderby_truncates_in_place() {
        let input = vec![elem(&["a"], 1.0), elem(&["b"], 2.0), elem(&["c"], 3.0)];
        let result =
            sort_and_truncate_instant_vector(input, &label_names(&["L"]), None, &[], Some(2));
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].labels.labels[0], "a");
        assert_eq!(result[1].labels.labels[0], "b");
    }

    #[test]
    fn nan_values_do_not_panic() {
        // partial_cmp returns None for NaN; we map to Equal to keep the comparator total.
        let input = vec![elem(&["a"], f64::NAN), elem(&["b"], 1.0), elem(&["c"], 2.0)];
        let order_by = vec![OrderByItem {
            column: "p99".to_string(),
            ascending: false,
        }];
        let result = sort_and_truncate_instant_vector(
            input,
            &label_names(&["L"]),
            Some("p99"),
            &order_by,
            None,
        );
        assert_eq!(result.len(), 3);
    }

    #[test]
    fn sql_post_processing_default_is_noop() {
        // Default == no ORDER BY, no LIMIT, no alias. apply() must hand back the
        // exact QueryResult unchanged (no allocation, no reorder).
        let post = SqlPostProcessing::default();
        let input = vec![elem(&["c"], 3.0), elem(&["a"], 1.0), elem(&["b"], 2.0)];
        let labels = KeyByLabelNames::new(vec!["L".to_string()]);
        let result = QueryResult::Vector(InstantVector {
            values: input.clone(),
            timestamp: 1234,
            has_value: true,
        });
        let out = post.apply(&labels, result);
        let QueryResult::Vector(v) = out else {
            panic!("expected vector");
        };
        let values: Vec<&str> = v
            .values
            .iter()
            .map(|e| e.labels.labels[0].as_str())
            .collect();
        assert_eq!(values, vec!["c", "a", "b"]);
        assert_eq!(v.timestamp, 1234);
    }

    #[test]
    fn sql_post_processing_applies_orderby_desc_limit() {
        // End-to-end check at the SqlPostProcessing layer: the wrapper unpacks
        // the vector, sorts and truncates, and re-wraps preserving timestamp.
        let post = SqlPostProcessing {
            aggregation_alias: Some("p99".to_string()),
            order_by: vec![OrderByItem {
                column: "p99".to_string(),
                ascending: false,
            }],
            limit: Some(2),
            having: None,
        };
        let labels = KeyByLabelNames::new(vec!["L".to_string()]);
        let input = vec![
            elem(&["a"], 1.0),
            elem(&["b"], 5.0),
            elem(&["c"], 3.0),
            elem(&["d"], 2.0),
        ];
        let result = QueryResult::Vector(InstantVector {
            values: input,
            timestamp: 9999,
            has_value: true,
        });
        let out = post.apply(&labels, result);
        let QueryResult::Vector(v) = out else {
            panic!("expected vector");
        };
        assert_eq!(v.timestamp, 9999);
        let values: Vec<f64> = v.values.iter().map(|e| e.value).collect();
        assert_eq!(values, vec![5.0, 3.0]);
    }
}

/// End-to-end SQL top-k pipeline tests for `CountMinSketchWithHeap`.
///
/// Covers both resolution paths:
///   * **query_config** — self-keyed single-aggregation reference
///   * **capability matching** — heap + paired `DeltaSetAggregator`, no query_config
///
/// Example query shape:
/// ```sql
/// SELECT srcip, COUNT(pkt_len) AS transfer_events
/// FROM netflow_table WHERE <1s window> GROUP BY srcip ORDER BY transfer_events DESC LIMIT n
/// ```
/// SQL detection promotes it to `Statistic::Topk`. On the query_config path the
/// heap is self-keyed; on the capability path a separate key aggregation is paired.
/// The pipeline sorts by value descending and truncates to `n`, without PromQL-style
/// metric-name prefixing (rows stay bare `(srcip, count)`).
///
/// Lives here alongside `detect_topk_tests` / `sort_and_truncate_tests` so all
/// SQL top-k coverage is co-located in the SQL handler. Unlike those pure-fn
/// modules this one builds a real `SimpleEngine` + store and runs the pipeline,
/// since the top-k execution path skips `SqlPostProcessing::apply` (its ordering
/// happens in `format_final_results` and truncation in `execute_query_pipeline`).
#[cfg(test)]
mod topk_pipeline_tests {
    use super::{QueryTimestamps, SimpleEngine};
    use crate::data_model::{
        AggregateCore, AggregationConfig, AggregationReference, AggregationType, CleanupPolicy,
        InferenceConfig, KeyByLabelValues, PrecomputedOutput, QueryConfig, QueryLanguage,
        SchemaConfig, StreamingConfig, WindowType,
    };
    use crate::precompute_operators::CountMinSketchWithHeapAccumulator;
    use crate::stores::simple_map_store::SimpleMapStore;
    use crate::stores::Store;
    use promql_utilities::data_model::KeyByLabelNames;
    use promql_utilities::query_logics::enums::Statistic;
    use sql_utilities::sqlhelper::{SQLSchema, Table};
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    const AGG_ID: u64 = 101;
    const METRIC: &str = "netflow_table";
    // AggregationConfig.metric is "{table_name}.{value_column}" for SQL
    // configs (see aggregation_config.rs's from_yaml deserialization) - the
    // capability-matching fixtures below must use this same combined form,
    // not the bare table name, to match what build_query_requirements_sql
    // constructs from a real query.
    const CAPABILITY_METRIC: &str = "netflow_table.pkt_len";
    // '2025-10-01 00:00:10' (UTC) in seconds.
    const QUERY_TIME: f64 = 1_759_276_810.0;

    /// Build a SQL engine whose only aggregation is a self-keyed
    /// `CountMinSketchWithHeap` over `netflow_table`, grouped globally (no
    /// partition labels) and aggregating the `srcip` heavy-hitter dimension.
    /// Returns the engine plus a handle to the shared store for inserting
    /// precomputed sketches.
    fn build_topk_engine() -> (SimpleEngine, Arc<SimpleMapStore>) {
        // Template stored in the inference config. Matches incoming top-k queries
        // structurally (ORDER BY / LIMIT / aliases are ignored by SQL pattern
        // matching), and references a single `CountMinSketchWithHeap` aggregation
        // so the engine resolves it self-keyed.
        let template = "SELECT srcip, COUNT(pkt_len) FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -1, NOW()) AND NOW() GROUP BY srcip";

        let value_cols: HashSet<String> = ["pkt_len"].iter().map(|s| s.to_string()).collect();
        let labels: HashSet<String> = ["srcip", "dstip", "proto"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let table = Table::new(METRIC.to_string(), "time".to_string(), value_cols, labels);
        let sql_schema = SQLSchema::new(vec![table]);

        let query_config = QueryConfig::new(template.to_string())
            .add_aggregation(AggregationReference::new(AGG_ID, None));

        let inference_config = InferenceConfig {
            schema: SchemaConfig::SQL(sql_schema),
            query_configs: vec![query_config],
            cleanup_policy: CleanupPolicy::NoCleanup,
        };

        let agg_config = AggregationConfig {
            aggregation_id: AGG_ID,
            aggregation_type: AggregationType::CountMinSketchWithHeap,
            aggregation_sub_type: String::new(),
            parameters: HashMap::new(),
            // Empty grouping: one global sketch. The GROUP BY column (`srcip`)
            // is the sketch's *aggregated* heavy-hitter dimension, not a
            // precompute partition key.
            grouping_labels: KeyByLabelNames::empty(),
            aggregated_labels: KeyByLabelNames::new(vec!["srcip".to_string()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 1000,
            slide_interval_ms: 1000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: String::new(),
            spatial_filter_normalized: String::new(),
            metric: METRIC.to_string(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: None,
            value_column: None,
        };

        let mut agg_configs = HashMap::new();
        agg_configs.insert(AGG_ID, agg_config);
        let streaming_config = Arc::new(StreamingConfig::new(agg_configs));

        let store = Arc::new(SimpleMapStore::new(
            streaming_config.clone(),
            CleanupPolicy::NoCleanup,
        ));

        let engine = SimpleEngine::new(
            store.clone(),
            inference_config,
            streaming_config,
            1000, // 1s scrape interval ⇒ the 1s window classifies as OnlySpatial
            QueryLanguage::sql,
        );
        (engine, store)
    }

    /// Incoming top-k query over a 1-second absolute window.
    fn topk_query(limit: u64) -> String {
        format!(
            "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -1, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10' \
             GROUP BY srcip ORDER BY transfer_events DESC LIMIT {limit}"
        )
    }

    /// Build a SQL engine whose only aggregation is a self-keyed
    /// `CountMinSketchWithHeap` precomputed over the *full 2-second* window,
    /// referenced by a query_config template with a matching 2s duration —
    /// same shape as `build_topk_engine`, just sized to a SpatioTemporal
    /// window instead of a single-scrape-interval one.
    ///
    /// Self-keyed resolution (`aggregation_id_for_key ==
    /// aggregation_id_for_value`) only happens via this query_config path
    /// (`find_query_config_sql` / `get_aggregation_id_info`'s single-reference
    /// case). The capability-matching fallback always pairs
    /// `CountMinSketchWithHeap` with a separate key aggregation (see
    /// `count_topk_capability_fallback_pairs_heap_with_key_agg`) — it doesn't
    /// know a heap can be self-keyed, so a SpatioTemporal top-k query with no
    /// matching query_config would fail to resolve today. That gap is
    /// tracked separately; this test targets `build_spatiotemporal_context`'s
    /// top-k *detection* (issue #498), not the capability-matching fallback.
    fn build_spatiotemporal_topk_engine() -> (SimpleEngine, Arc<SimpleMapStore>) {
        let template = "SELECT srcip, COUNT(pkt_len) FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -2, NOW()) AND NOW() GROUP BY srcip";

        let value_cols: HashSet<String> = ["pkt_len"].iter().map(|s| s.to_string()).collect();
        let labels: HashSet<String> = ["srcip", "dstip", "proto"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let table = Table::new(METRIC.to_string(), "time".to_string(), value_cols, labels);
        let sql_schema = SQLSchema::new(vec![table]);

        let query_config = QueryConfig::new(template.to_string())
            .add_aggregation(AggregationReference::new(AGG_ID, None));

        let inference_config = InferenceConfig {
            schema: SchemaConfig::SQL(sql_schema),
            query_configs: vec![query_config],
            cleanup_policy: CleanupPolicy::NoCleanup,
        };

        let agg_config = AggregationConfig {
            aggregation_id: AGG_ID,
            aggregation_type: AggregationType::CountMinSketchWithHeap,
            aggregation_sub_type: String::new(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::empty(),
            aggregated_labels: KeyByLabelNames::new(vec!["srcip".to_string()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 2000,
            slide_interval_ms: 2000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: String::new(),
            spatial_filter_normalized: String::new(),
            metric: METRIC.to_string(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: None,
            value_column: None,
        };

        let mut agg_configs = HashMap::new();
        agg_configs.insert(AGG_ID, agg_config);
        let streaming_config = Arc::new(StreamingConfig::new(agg_configs));

        let store = Arc::new(SimpleMapStore::new(
            streaming_config.clone(),
            CleanupPolicy::NoCleanup,
        ));

        let engine = SimpleEngine::new(
            store.clone(),
            inference_config,
            streaming_config,
            1000, // 1s scrape interval ⇒ a 2s query window classifies as SpatioTemporal
            QueryLanguage::sql,
        );
        (engine, store)
    }

    /// Incoming top-k query over a 2-second window grouped by a *subset* of
    /// labels (`srcip` only, out of `srcip`/`dstip`/`proto`) — the shape that
    /// classifies as `SpatioTemporal` rather than `OnlySpatial`.
    fn spatiotemporal_topk_query(limit: u64) -> String {
        format!(
            "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -2, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10' \
             GROUP BY srcip ORDER BY transfer_events DESC LIMIT {limit}"
        )
    }

    /// Incoming SUM top-k query over a 1-second absolute window.
    fn sum_topk_query(limit: u64) -> String {
        format!(
            "SELECT srcip, SUM(pkt_len) AS total_bytes FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -1, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10' \
             GROUP BY srcip ORDER BY total_bytes DESC LIMIT {limit}"
        )
    }

    /// Build a SQL engine whose only aggregation is a self-keyed, value-weighted
    /// (`count_events: false`) `CountMinSketchWithHeap` over `netflow_table`,
    /// referenced by a single-aggregation `SUM(pkt_len)` query_config. Mirrors
    /// `build_topk_engine` but for SUM top-k, so the engine resolves it
    /// self-keyed via the query_config path (the same path COUNT uses).
    fn build_sum_topk_engine() -> SimpleEngine {
        let template = "SELECT srcip, SUM(pkt_len) FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -1, NOW()) AND NOW() GROUP BY srcip";

        let value_cols: HashSet<String> = ["pkt_len"].iter().map(|s| s.to_string()).collect();
        let labels: HashSet<String> = ["srcip", "dstip", "proto"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let table = Table::new(METRIC.to_string(), "time".to_string(), value_cols, labels);
        let sql_schema = SQLSchema::new(vec![table]);

        let query_config = QueryConfig::new(template.to_string())
            .add_aggregation(AggregationReference::new(AGG_ID, None));

        let inference_config = InferenceConfig {
            schema: SchemaConfig::SQL(sql_schema),
            query_configs: vec![query_config],
            cleanup_policy: CleanupPolicy::NoCleanup,
        };

        // count_events: false ⇒ the heap is weighted by the summed value rather
        // than the event count (SUM semantics).
        let mut parameters = HashMap::new();
        parameters.insert("count_events".to_string(), serde_json::json!(false));
        let agg_config = AggregationConfig {
            aggregation_id: AGG_ID,
            aggregation_type: AggregationType::CountMinSketchWithHeap,
            aggregation_sub_type: String::new(),
            parameters,
            grouping_labels: KeyByLabelNames::empty(),
            aggregated_labels: KeyByLabelNames::new(vec!["srcip".to_string()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 1000,
            slide_interval_ms: 1000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: String::new(),
            spatial_filter_normalized: String::new(),
            metric: METRIC.to_string(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: None,
            value_column: None,
        };

        let mut agg_configs = HashMap::new();
        agg_configs.insert(AGG_ID, agg_config);
        let streaming_config = Arc::new(StreamingConfig::new(agg_configs));
        let store = Arc::new(SimpleMapStore::new(
            streaming_config.clone(),
            CleanupPolicy::NoCleanup,
        ));
        SimpleEngine::new(
            store,
            inference_config,
            streaming_config,
            1000,
            QueryLanguage::sql,
        )
    }

    const HEAP_COUNT_ID: u64 = 111;
    const HEAP_SUM_ID: u64 = 112;
    const HEAP_DEFAULT_ID: u64 = 113;
    const KEY_AGG_ID: u64 = 211;

    fn netflow_sql_schema() -> SQLSchema {
        let value_cols: HashSet<String> = ["pkt_len"].iter().map(|s| s.to_string()).collect();
        let labels: HashSet<String> = ["srcip", "dstip", "proto"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let table = Table::new(METRIC.to_string(), "time".to_string(), value_cols, labels);
        SQLSchema::new(vec![table])
    }

    /// `CountMinSketchWithHeap` for capability-matching tests. When `count_events`
    /// is `None`, the parameter is omitted so the config relies on the default
    /// (`count_events: true`).
    fn make_heap_agg(id: u64, count_events: Option<bool>) -> AggregationConfig {
        let mut parameters = HashMap::new();
        if let Some(count_events) = count_events {
            parameters.insert("count_events".to_string(), serde_json::json!(count_events));
        }
        AggregationConfig {
            aggregation_id: id,
            aggregation_type: AggregationType::CountMinSketchWithHeap,
            aggregation_sub_type: String::new(),
            parameters,
            grouping_labels: KeyByLabelNames::empty(),
            aggregated_labels: KeyByLabelNames::new(vec!["srcip".to_string()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 1000,
            slide_interval_ms: 1000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: String::new(),
            spatial_filter_normalized: String::new(),
            metric: CAPABILITY_METRIC.to_string(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: None,
            value_column: None,
        }
    }

    fn make_delta_set_key_agg(id: u64) -> AggregationConfig {
        AggregationConfig {
            aggregation_id: id,
            aggregation_type: AggregationType::DeltaSetAggregator,
            aggregation_sub_type: String::new(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::empty(),
            aggregated_labels: KeyByLabelNames::new(vec!["srcip".into()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 1000,
            slide_interval_ms: 1000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: String::new(),
            spatial_filter_normalized: String::new(),
            metric: CAPABILITY_METRIC.to_string(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: None,
            value_column: None,
        }
    }

    /// Engine with **no** query_configs so top-k resolves via capability matching.
    /// Always provisions a paired `DeltaSetAggregator` key aggregation.
    fn build_capability_fallback_engine(heap_configs: Vec<AggregationConfig>) -> SimpleEngine {
        let mut agg_configs = HashMap::new();
        for heap in &heap_configs {
            agg_configs.insert(heap.aggregation_id, heap.clone());
        }
        agg_configs.insert(KEY_AGG_ID, make_delta_set_key_agg(KEY_AGG_ID));

        let streaming_config = Arc::new(StreamingConfig::new(agg_configs));
        let store = Arc::new(SimpleMapStore::new(
            streaming_config.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let inference_config = InferenceConfig {
            schema: SchemaConfig::SQL(netflow_sql_schema()),
            query_configs: vec![],
            cleanup_policy: CleanupPolicy::NoCleanup,
        };
        SimpleEngine::new(
            store,
            inference_config,
            streaming_config,
            1000,
            QueryLanguage::sql,
        )
    }

    #[test]
    fn exact_registered_surrogate_wins_over_earlier_topk_structural_match() {
        const EXACT_ID: u64 = 212;
        let topk_template = "SELECT srcip, COUNT(pkt_len) AS updates FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -1, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10' \
             GROUP BY srcip ORDER BY updates DESC LIMIT 20";
        let exact_template = "SELECT srcip, COUNT(pkt_len) AS total_events FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -1, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10' \
             GROUP BY srcip";

        let inference_config = InferenceConfig {
            schema: SchemaConfig::SQL(netflow_sql_schema()),
            // Deliberately put the structurally-compatible top-k registration
            // first, matching the q007-before-q026 production configuration.
            query_configs: vec![
                QueryConfig::new(topk_template.to_string()).with_aggregations(vec![
                    AggregationReference::new(HEAP_COUNT_ID, None),
                    AggregationReference::new(KEY_AGG_ID, None),
                ]),
                QueryConfig::new(exact_template.to_string())
                    .add_aggregation(AggregationReference::new(EXACT_ID, None)),
            ],
            cleanup_policy: CleanupPolicy::NoCleanup,
        };

        let mut exact = make_heap_agg(EXACT_ID, None);
        exact.aggregation_type = AggregationType::MultipleSum;
        exact.aggregation_sub_type = "count".to_string();
        exact.parameters.clear();
        let mut configs = HashMap::new();
        configs.insert(HEAP_COUNT_ID, make_heap_agg(HEAP_COUNT_ID, Some(true)));
        configs.insert(KEY_AGG_ID, make_delta_set_key_agg(KEY_AGG_ID));
        configs.insert(EXACT_ID, exact);
        let streaming_config = Arc::new(StreamingConfig::new(configs));
        let store = Arc::new(SimpleMapStore::new(
            streaming_config.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store,
            inference_config,
            streaming_config,
            1000,
            QueryLanguage::sql,
        );

        let context = engine
            .build_query_execution_context_sql(exact_template.to_string(), QUERY_TIME)
            .expect("exact surrogate should resolve");
        assert_eq!(context.agg_info.aggregation_id_for_key, EXACT_ID);
        assert_eq!(context.agg_info.aggregation_id_for_value, EXACT_ID);
        assert_eq!(
            context.agg_info.aggregation_type_for_value,
            AggregationType::MultipleSum
        );
    }

    #[test]
    fn capability_topk_rejects_other_dimension_and_unmaintained_filter() {
        let engine = build_capability_fallback_engine(vec![make_heap_agg(AGG_ID, Some(true))]);
        assert!(engine
            .build_query_execution_context_sql(topk_query(5), QUERY_TIME)
            .is_some());
        assert!(engine
            .build_query_execution_context_sql(topk_query(5).replace("srcip", "dstip"), QUERY_TIME)
            .is_none());
        assert!(engine
            .build_query_execution_context_sql(
                topk_query(5).replace("GROUP BY", "AND proto = 'tcp' GROUP BY"),
                QUERY_TIME
            )
            .is_none());
    }

    fn make_med_cms_agg(id: u64, sub_type: &str) -> AggregationConfig {
        AggregationConfig {
            aggregation_id: id,
            aggregation_type: AggregationType::CountMinSketch,
            aggregation_sub_type: sub_type.to_string(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::empty(),
            aggregated_labels: KeyByLabelNames::new(vec!["origin_as".to_string()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 86_400_000,
            slide_interval_ms: 86_400_000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: "collector = 'rrc00' AND operation = 'A'".to_string(),
            spatial_filter_normalized: asap_types::utils::normalize_spatial_filter(
                "collector = 'rrc00' AND operation = 'A'",
            ),
            metric: "derived_value_med_bgp.med".to_string(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some("derived_value_med_bgp".to_string()),
            value_column: Some("med".to_string()),
        }
    }

    fn make_med_key_agg(id: u64) -> AggregationConfig {
        AggregationConfig {
            aggregation_id: id,
            aggregation_type: AggregationType::DeltaSetAggregator,
            aggregation_sub_type: String::new(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::empty(),
            aggregated_labels: KeyByLabelNames::new(vec!["origin_as".to_string()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 86_400_000,
            slide_interval_ms: 86_400_000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: "collector = 'rrc00' AND operation = 'A'".to_string(),
            spatial_filter_normalized: asap_types::utils::normalize_spatial_filter(
                "collector = 'rrc00' AND operation = 'A'",
            ),
            metric: "derived_value_med_bgp.med".to_string(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some("derived_value_med_bgp".to_string()),
            value_column: Some("med".to_string()),
        }
    }

    fn build_avg_branch_resolution_engine(planner_selected_exact_pair: bool) -> SimpleEngine {
        let value_cols: HashSet<String> = ["med"].iter().map(|s| s.to_string()).collect();
        let labels: HashSet<String> = ["origin_as", "collector", "operation"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let table = Table::new(
            "derived_value_med_bgp".to_string(),
            "timestamp".to_string(),
            value_cols,
            labels,
        );
        let sql_schema = SQLSchema::new(vec![table]);

        let template = "SELECT origin_as, AVG(med) AS avg_med FROM derived_value_med_bgp \
             WHERE collector = 'rrc00' AND operation = 'A' \
             AND timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
             GROUP BY origin_as";
        let references = if planner_selected_exact_pair {
            // This is the workload planner's current encoding: the two
            // physical component states are registered directly, without a
            // separate key-enumeration reference.
            vec![
                AggregationReference::new(302, None),
                AggregationReference::new(303, None),
            ]
        } else {
            vec![
                AggregationReference::new(301, None),
                AggregationReference::new(302, None),
                AggregationReference::new(301, None),
                AggregationReference::new(303, None),
            ]
        };
        let query_config = QueryConfig::new(template.to_string()).with_aggregations(references);
        let inference_config = InferenceConfig {
            schema: SchemaConfig::SQL(sql_schema),
            query_configs: vec![query_config],
            cleanup_policy: CleanupPolicy::NoCleanup,
        };

        let mut agg_configs = HashMap::new();
        agg_configs.insert(301, make_med_key_agg(301));
        let mut sum = make_med_cms_agg(302, "sum");
        let mut count = make_med_cms_agg(303, "count");
        if planner_selected_exact_pair {
            sum.aggregation_type = AggregationType::MultipleSum;
            count.aggregation_type = AggregationType::MultipleSum;
        }
        agg_configs.insert(302, sum);
        agg_configs.insert(303, count);
        let streaming_config = Arc::new(StreamingConfig::new(agg_configs));
        let store = Arc::new(SimpleMapStore::new(
            streaming_config.clone(),
            CleanupPolicy::NoCleanup,
        ));
        SimpleEngine::new(
            store,
            inference_config,
            streaming_config,
            86_400_000,
            QueryLanguage::sql,
        )
    }

    #[test]
    fn multi_agg_avg_query_config_selects_sum_and_count_subtypes_per_branch() {
        let engine = build_avg_branch_resolution_engine(false);
        let sum_query = "SELECT origin_as, SUM(med) AS avg_med FROM derived_value_med_bgp \
             WHERE collector = 'rrc00' AND operation = 'A' \
             AND timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
             GROUP BY origin_as";
        let count_query = sum_query.replace("SUM(med)", "COUNT(med)");

        let sum_context = engine
            .build_query_execution_context_sql(sum_query.to_string(), 1_704_153_600.0)
            .expect("SUM branch should resolve from the scoped multi-agg query_config");
        let count_context = engine
            .build_query_execution_context_sql(count_query, 1_704_153_600.0)
            .expect("COUNT branch should resolve from the scoped multi-agg query_config");

        assert_eq!(sum_context.agg_info.aggregation_id_for_key, 301);
        assert_eq!(sum_context.agg_info.aggregation_id_for_value, 302);
        assert_eq!(count_context.agg_info.aggregation_id_for_key, 301);
        assert_eq!(count_context.agg_info.aggregation_id_for_value, 303);
    }

    #[test]
    fn planner_selected_two_state_avg_resolves_each_exact_component_directly() {
        let engine = build_avg_branch_resolution_engine(true);
        let sum_query = "SELECT origin_as, SUM(med) AS avg_med FROM derived_value_med_bgp \
             WHERE collector = 'rrc00' AND operation = 'A' \
             AND timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
             GROUP BY origin_as";
        let count_query = sum_query.replace("SUM(med)", "COUNT(med)");

        let sum_context = engine
            .build_query_execution_context_sql(sum_query.to_string(), 1_704_153_600.0)
            .expect("SUM branch must resolve to the selected exact sum state");
        let count_context = engine
            .build_query_execution_context_sql(count_query, 1_704_153_600.0)
            .expect("COUNT branch must resolve to the selected exact count state");

        assert_eq!(sum_context.agg_info.aggregation_id_for_key, 302);
        assert_eq!(sum_context.agg_info.aggregation_id_for_value, 302);
        assert_eq!(count_context.agg_info.aggregation_id_for_key, 303);
        assert_eq!(count_context.agg_info.aggregation_id_for_value, 303);
    }

    #[test]
    fn sum_topk_resolves_self_keyed_heap() {
        // SUM(col) ORDER BY DESC LIMIT k is a top-k query and, like COUNT,
        // resolves self-keyed through the single-aggregation query_config path.
        let engine = build_sum_topk_engine();
        let context = engine
            .build_query_execution_context_sql(sum_topk_query(5), QUERY_TIME)
            .expect("SUM top-k should build a context via the query_config path");

        assert_eq!(
            context.metadata.statistic_to_compute,
            Statistic::Topk,
            "SUM ... ORDER BY <alias> DESC LIMIT n must be promoted to Topk",
        );
        assert_eq!(
            context.metadata.query_kwargs.get("k").map(String::as_str),
            Some("5"),
        );
        // Self-keyed: heap supplies both keys and values, so key id == value id
        // and no separate keys query is planned.
        assert_eq!(
            context.agg_info.aggregation_id_for_key,
            context.agg_info.aggregation_id_for_value,
        );
        assert_eq!(context.agg_info.aggregation_id_for_value, AGG_ID);
        assert!(context.store_plan.keys_query.is_none());
    }

    #[test]
    fn detects_topk_and_resolves_self_keyed_heap() {
        let (engine, _store) = build_topk_engine();
        let context = engine
            .build_query_execution_context_sql(topk_query(10), QUERY_TIME)
            .expect("top-k query should build a context via the query_config path");

        assert_eq!(
            context.metadata.statistic_to_compute,
            Statistic::Topk,
            "ORDER BY <count alias> DESC LIMIT n must be promoted to Topk",
        );
        assert_eq!(
            context.metadata.query_kwargs.get("k").map(String::as_str),
            Some("10"),
            "LIMIT should be threaded through as the `k` kwarg",
        );
        // Self-keyed: the heap supplies both keys and counts, so no separate
        // key aggregation / keys query is planned.
        assert_eq!(
            context.agg_info.aggregation_id_for_key,
            context.agg_info.aggregation_id_for_value,
        );
        assert!(context.store_plan.keys_query.is_none());
    }

    /// `build_spatiotemporal_context` (issue #498) must run the same top-k
    /// detection as the `OnlyTemporal`/`OnlySpatial` path: a `SpatioTemporal`
    /// query (multi-interval window, subset of labels) shaped like
    /// `COUNT ... GROUP BY <key> ORDER BY <alias> DESC LIMIT k` still resolves
    /// to `Statistic::Topk` with `k` threaded through, self-keyed to the same
    /// sketch the query_config template resolves for plain COUNT.
    #[test]
    fn spatiotemporal_query_detects_topk_and_resolves_self_keyed_heap() {
        let (engine, _store) = build_spatiotemporal_topk_engine();
        let context = engine
            .build_query_execution_context_sql(spatiotemporal_topk_query(10), QUERY_TIME)
            .expect("SpatioTemporal top-k query should build a context via the query_config path");

        assert_eq!(
            context.metadata.statistic_to_compute,
            Statistic::Topk,
            "ORDER BY <count alias> DESC LIMIT n must be promoted to Topk even under SpatioTemporal classification",
        );
        assert_eq!(
            context.metadata.query_kwargs.get("k").map(String::as_str),
            Some("10"),
            "LIMIT should be threaded through as the `k` kwarg",
        );
        assert_eq!(
            context.agg_info.aggregation_id_for_key, context.agg_info.aggregation_id_for_value,
            "self-keyed: the heap supplies both keys and counts",
        );
    }

    #[test]
    fn returns_top_k_srcips_sorted_descending() {
        let (engine, store) = build_topk_engine();

        // Build the context first so we can insert the sketch into exactly the
        // window the store plan will query.
        let context = engine
            .build_query_execution_context_sql(topk_query(10), QUERY_TIME)
            .expect("context should build");
        let window = &context.store_plan.values_query;

        // 15 distinct srcips with strictly increasing counts 10, 20, ... 150.
        // A width-1024 / depth-3 sketch makes collisions among 15 keys
        // effectively impossible, so estimates equal the inserted counts.
        let mut sketch = CountMinSketchWithHeapAccumulator::new(3, 1024, 32);
        for i in 1..=15u64 {
            let srcip = format!("10.0.0.{i}");
            sketch.inner.update(&srcip, (i * 10) as f64);
        }

        let output =
            PrecomputedOutput::new(window.start_timestamp, window.end_timestamp, None, AGG_ID);
        store
            .insert_precomputed_output(output, Box::new(sketch))
            .expect("insert should succeed");

        // enable_topk_limiting=true (truncate to k via heap), formatting=false
        // (SQL rows stay bare, no __name__ prefix).
        let results = engine
            .execute_query_pipeline(&context, true, false)
            .expect("pipeline should produce results");

        assert_eq!(results.len(), 10, "LIMIT 10 must truncate to 10 rows");

        // Sorted by count descending.
        for pair in results.windows(2) {
            assert!(
                pair[0].value >= pair[1].value,
                "results must be sorted by count descending: {} then {}",
                pair[0].value,
                pair[1].value,
            );
        }

        // Highest count first; bare single-label rows (no metric-name prefix).
        assert_eq!(results[0].labels.labels, vec!["10.0.0.15".to_string()]);
        assert_eq!(results[0].value, 150.0);
        for element in &results {
            assert_eq!(
                element.labels.labels.len(),
                1,
                "SQL top-k rows carry only the GROUP BY column, never a metric prefix",
            );
        }

        // The returned set is exactly the 10 largest srcips (6..=15).
        let returned: HashSet<String> =
            results.iter().map(|e| e.labels.labels[0].clone()).collect();
        let expected: HashSet<String> = (6..=15u64).map(|i| format!("10.0.0.{i}")).collect();
        assert_eq!(returned, expected);
    }

    #[test]
    fn count_topk_capability_fallback_uses_self_keyed_heap() {
        let engine =
            build_capability_fallback_engine(vec![make_heap_agg(HEAP_COUNT_ID, Some(true))]);
        let context = engine
            .build_query_execution_context_sql(topk_query(10), QUERY_TIME)
            .expect("COUNT top-k should resolve via capability matching");

        assert_eq!(context.metadata.statistic_to_compute, Statistic::Topk);
        assert_eq!(
            context.agg_info.aggregation_id_for_value, HEAP_COUNT_ID,
            "count-weighted heap must be the value aggregation",
        );
        assert_eq!(
            context.agg_info.aggregation_id_for_key, HEAP_COUNT_ID,
            "heap-backed top-k must use its own bounded candidate index",
        );
        assert_eq!(
            context.agg_info.aggregation_id_for_key,
            context.agg_info.aggregation_id_for_value,
        );
        assert!(
            context.store_plan.keys_query.is_none(),
            "self-keyed heaps must not plan a separate exact key query",
        );
    }

    #[test]
    fn self_keyed_heap_ignores_obsolete_key_temporal_levels() {
        let engine =
            build_capability_fallback_engine(vec![make_heap_agg(HEAP_COUNT_ID, Some(true))]);
        let context = engine
            .build_query_execution_context_sql(topk_query(10), QUERY_TIME)
            .expect("COUNT top-k should resolve via capability matching");
        let mut agg_info = context.agg_info.clone();
        // A stale key hierarchy must not make a self-keyed heap issue a
        // separate key-store read.
        agg_info.temporal_levels_for_key = vec![(KEY_AGG_ID, 60_000), (99_001, 300_000)];
        let timestamps = QueryTimestamps {
            start_timestamp: context.store_plan.values_query.start_timestamp,
            end_timestamp: context.store_plan.values_query.end_timestamp,
        };

        let (plan, _) = engine
            .create_store_query_plan(&context.metric, &timestamps, &agg_info)
            .expect("store plan should be created");

        assert!(plan.keys_query.is_none());
        assert!(
            plan.keys_temporal_cover.is_none(),
            "self-keyed heaps must not construct a key-store temporal cover",
        );
    }

    #[test]
    fn heap_candidates_take_precedence_over_an_empty_separate_key_index() {
        let engine =
            build_capability_fallback_engine(vec![make_heap_agg(HEAP_COUNT_ID, Some(true))]);
        let mut sketch = CountMinSketchWithHeapAccumulator::new(3, 1024, 32);
        sketch.inner.update("prefix-a", 17.0);
        sketch.inner.update("prefix-b", 9.0);

        let mut values: HashMap<Option<KeyByLabelValues>, Box<dyn AggregateCore>> = HashMap::new();
        values.insert(None, Box::new(sketch));
        let keys: HashMap<Option<KeyByLabelValues>, Box<dyn AggregateCore>> = HashMap::new();

        let result = engine
            .collect_all_results(&values, Some(&keys), &Statistic::Topk, &HashMap::new())
            .expect("heap should enumerate its own candidates");

        assert_eq!(result.len(), 2);
        assert_eq!(
            result.get(&Some(KeyByLabelValues {
                labels: vec!["prefix-a".to_string()],
            })),
            Some(&17.0),
        );
    }

    #[test]
    fn heap_pipeline_does_not_read_a_delta_key_store() {
        let engine =
            build_capability_fallback_engine(vec![make_heap_agg(HEAP_COUNT_ID, Some(true))]);
        let context = engine
            .build_query_execution_context_sql(topk_query(10), QUERY_TIME)
            .expect("COUNT top-k should resolve via capability matching");
        assert!(context.store_plan.keys_query.is_none());

        let mut sketch = CountMinSketchWithHeapAccumulator::new(3, 1024, 32);
        sketch.inner.update("prefix-a", 17.0);
        let window = &context.store_plan.values_query;
        let output = PrecomputedOutput::new(
            window.start_timestamp,
            window.end_timestamp,
            None,
            HEAP_COUNT_ID,
        );
        engine
            .store
            .insert_precomputed_output(output, Box::new(sketch))
            .expect("value heap should be inserted");

        // No DeltaSet object is inserted. Execution succeeds solely from the
        // self-keyed heap.
        let results = engine
            .execute_query_pipeline(&context, true, false)
            .expect("self-keyed heap should serve without a DeltaSet read");
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].labels.labels, vec!["prefix-a".to_string()]);
        assert_eq!(results[0].value, 17.0);
    }

    #[test]
    fn count_topk_capability_fallback_picks_count_weighted_when_both_heaps_exist() {
        let engine = build_capability_fallback_engine(vec![
            make_heap_agg(HEAP_COUNT_ID, Some(true)),
            make_heap_agg(HEAP_SUM_ID, Some(false)),
        ]);
        let context = engine
            .build_query_execution_context_sql(topk_query(10), QUERY_TIME)
            .expect("COUNT top-k should pick the count_events: true sketch");

        assert_eq!(
            context.agg_info.aggregation_id_for_value, HEAP_COUNT_ID,
            "COUNT top-k must not pick the sum-weighted sketch when both exist",
        );
    }

    #[test]
    fn count_topk_capability_fallback_defaults_count_events_true() {
        // Heap omits `count_events`; matcher treats that as count semantics.
        let engine = build_capability_fallback_engine(vec![make_heap_agg(HEAP_DEFAULT_ID, None)]);
        let context = engine
            .build_query_execution_context_sql(topk_query(10), QUERY_TIME)
            .expect("COUNT top-k should match a sketch with default count_events");

        assert_eq!(
            context.agg_info.aggregation_id_for_value, HEAP_DEFAULT_ID,
            "default (no flag) heap must serve COUNT top-k",
        );
    }

    #[test]
    fn sum_topk_capability_fallback_picks_value_weighted_heap() {
        let engine = build_capability_fallback_engine(vec![
            make_heap_agg(HEAP_COUNT_ID, Some(true)),
            make_heap_agg(HEAP_SUM_ID, Some(false)),
        ]);
        let context = engine
            .build_query_execution_context_sql(sum_topk_query(5), QUERY_TIME)
            .expect("SUM top-k should resolve via capability matching");

        assert_eq!(context.metadata.statistic_to_compute, Statistic::Topk);
        assert_eq!(
            context.agg_info.aggregation_id_for_value, HEAP_SUM_ID,
            "SUM top-k must pick the count_events: false sketch",
        );
        assert_eq!(context.agg_info.aggregation_id_for_key, HEAP_SUM_ID);
        assert!(context.store_plan.keys_query.is_none());
    }

    #[test]
    fn sum_topk_capability_fallback_rejects_count_only_default_heap() {
        // Only a default (count-weighted) sketch exists; SUM top-k cannot be served.
        let engine = build_capability_fallback_engine(vec![make_heap_agg(HEAP_DEFAULT_ID, None)]);
        assert!(
            engine
                .build_query_execution_context_sql(sum_topk_query(5), QUERY_TIME)
                .is_none(),
            "SUM top-k must not fall back to a count_events-default sketch",
        );
    }
}

/// SQL predicates carry exact event-time boundaries. They must not be rounded
/// to the physical ingestion batch interval.
#[cfg(test)]
mod spatiotemporal_timestamp_alignment_tests {
    use super::SimpleEngine;
    use crate::data_model::{
        AggregationConfig, AggregationReference, AggregationType, CleanupPolicy, InferenceConfig,
        QueryConfig, QueryLanguage, SchemaConfig, StreamingConfig, WindowType,
    };
    use crate::stores::simple_map_store::SimpleMapStore;
    use chrono::{TimeZone, Utc};
    use promql_utilities::data_model::KeyByLabelNames;
    use sql_utilities::sqlhelper::{SQLSchema, Table};
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    /// SQL date literals are interpreted as UTC by the parser.
    fn sql_epoch_ms(second: u32) -> i64 {
        Utc.with_ymd_and_hms(2025, 10, 1, 0, 0, second)
            .single()
            .expect("2025-10-01 00:00:xx is unambiguous in any timezone")
            .timestamp()
            * 1000
    }

    /// A SpatioTemporal SQL engine (GROUP BY a subset of labels, 2s window)
    /// with a 300ms scrape interval — deliberately not a divisor of 1000ms,
    /// so a whole-second literal timestamp is misaligned unless its seconds
    /// value happens to be a multiple of 0.3s.
    fn build_engine() -> SimpleEngine {
        let labels: HashSet<String> = ["L1", "L2"].iter().map(|s| s.to_string()).collect();
        let value_cols: HashSet<String> = ["value"].iter().map(|s| s.to_string()).collect();
        let table = Table::new(
            "cpu_usage".to_string(),
            "time".to_string(),
            value_cols,
            labels,
        );
        let sql_schema = SQLSchema::new(vec![table]);

        const AGG_ID: u64 = 1;
        let template = "SELECT L1, SUM(value) FROM cpu_usage \
             WHERE time BETWEEN DATEADD(s, -2, NOW()) AND NOW() GROUP BY L1";
        let query_config = QueryConfig::new(template.to_string())
            .add_aggregation(AggregationReference::new(AGG_ID, None));

        let inference_config = InferenceConfig {
            schema: SchemaConfig::SQL(sql_schema),
            query_configs: vec![query_config],
            cleanup_policy: CleanupPolicy::NoCleanup,
        };

        let agg_config = AggregationConfig {
            aggregation_id: AGG_ID,
            aggregation_type: AggregationType::Sum,
            aggregation_sub_type: String::new(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::new(vec!["L1".to_string()]),
            aggregated_labels: KeyByLabelNames::empty(),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 2000,
            slide_interval_ms: 2000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: String::new(),
            spatial_filter_normalized: String::new(),
            metric: "cpu_usage".to_string(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: None,
            value_column: None,
        };

        let mut agg_configs = HashMap::new();
        agg_configs.insert(AGG_ID, agg_config);
        let streaming_config = Arc::new(StreamingConfig::new(agg_configs));
        let store = Arc::new(SimpleMapStore::new(
            streaming_config.clone(),
            CleanupPolicy::NoCleanup,
        ));

        SimpleEngine::new(
            store,
            inference_config,
            streaming_config,
            300, // scrape interval, ms — not a divisor of 1000
            QueryLanguage::sql,
        )
    }

    #[test]
    fn explicit_misaligned_end_timestamp_is_preserved() {
        // Find a whole second in [0, 12) whose epoch-ms is not a multiple of
        // the deliberately awkward 300ms ingestion interval.
        let (_second, end_ms) = (0..12u32)
            .map(|s| (s, sql_epoch_ms(s)))
            .find(|(_, ms)| ms % 300 != 0)
            .expect("a misaligned second must exist in any timezone");
        assert_eq!(
            build_engine().align_end_timestamp_sql(end_ms as u64),
            end_ms as u64,
            "an explicit SQL end_timestamp must not be rounded to the ingestion interval"
        );
    }

    #[test]
    fn already_aligned_end_timestamp_is_unchanged() {
        // Find a whole second in [0, 12) whose epoch-ms already lands on a
        // 300ms boundary.
        let (_second, end_ms) = (0..12u32)
            .map(|s| (s, sql_epoch_ms(s)))
            .find(|(_, ms)| ms % 300 == 0)
            .expect("an aligned second must exist in any timezone");

        assert_eq!(
            build_engine().align_end_timestamp_sql(end_ms as u64),
            end_ms as u64,
            "an already-aligned end_timestamp must be left unchanged (snap is a no-op)"
        );
    }
}

#[cfg(test)]
mod semantic_residual_plan_tests {
    use super::{
        aligned_bucket_slice, bucketed_output_aggregation_refs, bucketed_output_temporal_cover,
        clickhouse_round_float, logical_bucket_start, QueryResult, SimpleEngine, SqlResidualOp,
        LAST_FUSED_MULTISUM_ANCHOR_GROUPS, LAST_FUSED_MULTISUM_NON_ANCHOR_KEY_CLONES,
        LAST_FUSED_MULTISUM_ROWS_AFTER_HAVING,
    };
    use crate::data_model::{
        AggregationConfig, AggregationReference, AggregationType, CleanupPolicy, InferenceConfig,
        PrecomputedOutput, QueryConfig, QueryLanguage, SchemaConfig, StreamingConfig, WindowType,
    };
    use crate::precompute_operators::{CountMinSketchWithHeapAccumulator, MultipleSumAccumulator};
    use crate::stores::simple_map_store::SimpleMapStore;
    use crate::stores::Store;
    use crate::KeyByLabelValues;
    use promql_utilities::data_model::KeyByLabelNames;
    use sql_utilities::ast_matching::SQLPatternParser;
    use sql_utilities::sqlhelper::{SQLSchema, Table};
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    #[test]
    fn float_rounding_matches_clickhouse_ties_to_even() {
        assert_eq!(clickhouse_round_float(2.5, 0), 2.0);
        assert_eq!(clickhouse_round_float(3.5, 0), 4.0);
        assert_eq!(clickhouse_round_float(2.125, 2), 2.12);
        assert_eq!(clickhouse_round_float(2.375, 2), 2.38);
    }

    #[test]
    fn bucketed_outputs_select_their_own_exact_temporal_level() {
        let query = QueryConfig::new("bucketed".into()).with_aggregations(vec![
            AggregationReference::new(11, Some(61)).with_temporal_level("announcements", 60_000),
            AggregationReference::new(12, Some(13)).with_temporal_level("announcements", 300_000),
            AggregationReference::new(21, Some(61)).with_temporal_level("withdrawals", 60_000),
            AggregationReference::new(22, Some(13)).with_temporal_level("withdrawals", 300_000),
        ]);

        let selected = bucketed_output_aggregation_refs(&query, 2, 60_000).unwrap();
        assert_eq!(
            selected
                .into_iter()
                .map(|reference| reference.aggregation_id)
                .collect::<Vec<_>>(),
            vec![11, 21]
        );
    }

    fn engine() -> SimpleEngine {
        let labels: HashSet<String> = [
            "collector",
            "operation",
            "prefix",
            "origin_as",
            "asn",
            "as_edge",
            "hour",
            "day",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let values: HashSet<String> = ["med", "local_pref"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let table = Table::new("bgp_updates".into(), "timestamp".into(), values, labels);
        let schema = SQLSchema::new(vec![table]);
        let streaming = Arc::new(StreamingConfig::new(HashMap::new()));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        SimpleEngine::new(
            store,
            InferenceConfig {
                schema: SchemaConfig::SQL(schema),
                query_configs: vec![],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        )
    }

    #[test]
    fn representative_queries_lower_to_semantic_residual_ops() {
        let engine = engine();
        let time = 1_704_096_000.0;
        let cases = [
            (
                "SELECT origin_as, countIf(operation = 'W') / greatest(count(), 1) AS ratio \
                 FROM bgp_updates WHERE timestamp >= '2024-01-01 00:00:00' AND timestamp < '2024-01-01 01:00:00' \
                 GROUP BY origin_as",
                SqlResidualOp::Divide,
            ),
            (
                "SELECT origin_as, count(*) AS c, uniqExact(prefix) AS p \
                 FROM bgp_updates WHERE timestamp >= '2024-01-01 00:00:00' AND timestamp < '2024-01-01 01:00:00' \
                 GROUP BY origin_as",
                SqlResidualOp::ProjectJoin,
            ),
            (
                "SELECT peer_asn, cnt, sum(cnt) OVER (ORDER BY cnt DESC) AS running_total FROM \
                 (SELECT peer_asn, count(*) AS cnt FROM bgp.bgp_updates WHERE collector = 'rrc00' \
                 AND timestamp >= '2024-01-01 00:00:00' AND timestamp < '2024-02-01 00:00:00' \
                 GROUP BY peer_asn) ORDER BY cnt DESC LIMIT 40",
                SqlResidualOp::CumulativeSum,
            ),
            (
                "SELECT update_count, count(*) AS num_prefixes FROM ( \
                 SELECT prefix, count(*) AS update_count FROM bgp.bgp_updates WHERE collector = 'rrc00' \
                 AND timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
                 GROUP BY prefix ) GROUP BY update_count ORDER BY update_count",
                SqlResidualOp::RebucketHistogram,
            ),
            (
                "SELECT prefix, count(*) AS withdrawal_events FROM bgp.bgp_updates \
                 WHERE collector = 'rrc00' AND operation = 'W' \
                 AND timestamp >= '2024-01-31 00:00:00' AND timestamp < '2024-02-01 00:00:00' \
                 AND prefix NOT IN (SELECT prefix FROM bgp.bgp_updates \
                 WHERE collector = 'rrc00' AND operation = 'A' \
                 AND timestamp >= '2024-01-31 00:00:00' AND timestamp < '2024-02-01 00:00:00') \
                 GROUP BY prefix ORDER BY withdrawal_events DESC LIMIT 30",
                SqlResidualOp::SemiJoin,
            ),
        ];
        for (query, expected) in cases {
            assert_eq!(
                engine.classify_sql_residual_op(query, time),
                expected,
                "{query}"
            );
        }

        let q012 = "SELECT toDate(timestamp) AS day, uniqExact(prefix) AS distinct_prefixes \
                    FROM bgp_updates WHERE collector = 'rrc00' \
                    AND timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
                    GROUP BY day ORDER BY day";
        let q012_plan = engine.lower_sql_serving_plan(q012, time);
        assert_eq!(
            q012_plan.residual,
            SqlResidualOp::SortLimitFilter,
            "q012 must use the generic grouped-cardinality path, not BucketedCountIf"
        );
        assert!(
            q012_plan
                .rewritten_query
                .contains("derived_value_prefix_bgp_updates"),
            "q012 must be rewritten to its derived-value table, got {}",
            q012_plan.rewritten_query
        );

        let q054 = "SELECT peer_ip, min(timestamp) AS first_seen, max(timestamp) AS last_seen, \
                    count(*) AS total_updates FROM bgp_updates WHERE collector = 'rrc00' \
                    AND timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
                    GROUP BY peer_ip ORDER BY total_updates DESC LIMIT 30";
        let q054_plan = engine.lower_sql_serving_plan(q054, time);
        assert_eq!(q054_plan.residual, SqlResidualOp::ProjectJoin);
        assert_eq!(q054_plan.rewritten_query, q054);
        assert_eq!(q054_plan.inputs.len(), 3);

        let q124 =
            "SELECT peer_asn, uniqExact(prefix) AS distinct_prefixes, count(*) AS total_updates \
                    FROM bgp_updates WHERE operation = 'A' \
                    AND timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
                    GROUP BY peer_asn ORDER BY total_updates DESC LIMIT 10";
        let q124_plan = engine.lower_sql_serving_plan(q124, time);
        assert_eq!(q124_plan.residual, SqlResidualOp::ProjectJoin);
        assert_eq!(q124_plan.rewritten_query, q124);
        assert_eq!(q124_plan.inputs.len(), 2);
    }

    #[test]
    fn grand_total_percentage_precedes_generic_multi_aggregate_dispatch() {
        let engine = engine();
        let time = 1_704_096_000.0;
        for query in [
            "SELECT operation, count(*) AS cnt, round(count(*) * 100.0 / sum(count(*)) OVER (), 2) AS pct \
             FROM bgp_updates WHERE timestamp >= '2024-01-01 00:00:00' AND timestamp < '2024-01-01 01:00:00' \
             GROUP BY operation",
            "SELECT peer_asn, count(*) AS cnt, round(count(*) * 100.0 / sum(count(*)) OVER (), 2) AS pct_of_day \
             FROM bgp_updates WHERE timestamp >= '2024-01-01 00:00:00' AND timestamp < '2024-01-01 01:00:00' \
             GROUP BY peer_asn ORDER BY cnt DESC LIMIT 5",
        ] {
            let plan = engine.lower_sql_serving_plan(query, time);
            assert_eq!(plan.residual, SqlResidualOp::PercentOfTotal, "{query}");
            assert_eq!(plan.inputs.len(), 1, "percentage output is residual, not state");
        }
    }

    #[test]
    fn derived_ratio_precedes_generic_multi_aggregate_dispatch() {
        let engine = engine();
        let time = 1_704_096_000.0;
        let q506 = "SELECT splitByChar(' ', as_path)[-1] AS origin_asn, \
                    count(*) AS announcement_count, \
                    uniqExact(prefix) AS distinct_prefixes, \
                    round(count(*) / greatest(uniqExact(prefix), 1), 2) AS announcements_per_prefix \
                    FROM bgp_updates WHERE collector = 'rrc00' AND operation = 'A' AND as_path != '' \
                    AND timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-02 01:00:00' \
                    GROUP BY origin_asn \
                    ORDER BY announcements_per_prefix DESC, announcement_count DESC, origin_asn \
                    LIMIT 50";

        let plan = engine.lower_sql_serving_plan(q506, time);
        assert_eq!(plan.residual, SqlResidualOp::Divide);
        assert_eq!(plan.rewritten_query, q506);
        assert_eq!(plan.computed_group_by_alias.as_deref(), Some("origin_asn"));
        assert_eq!(plan.inputs.len(), 2);
    }

    #[test]
    fn partial_hour_uses_hour_floor_label_and_requested_slice() {
        let hour = 3_600_000;
        let start = 10 * 60_000;
        let end = 90 * 60_000;
        assert_eq!(aligned_bucket_slice(start, end, hour), (0, hour));
        assert_eq!(aligned_bucket_slice(hour, end, hour), (hour, end));
    }

    #[test]
    fn physical_five_minute_panes_map_to_their_logical_hour() {
        const FIVE_MINUTES: u64 = 5 * 60 * 1000;
        const HOUR: u64 = 60 * 60 * 1000;
        let hour_start = 1_704_153_600_000;

        for pane in 0..12 {
            assert_eq!(
                logical_bucket_start(hour_start + pane * FIVE_MINUTES, HOUR, 0),
                hour_start
            );
        }
        assert_eq!(
            logical_bucket_start(hour_start + HOUR, HOUR, 0),
            hour_start + HOUR
        );
    }

    #[test]
    fn bucketed_partial_hour_uses_fine_boundary_panes_without_coarser_states() {
        const FIVE_MINUTES: u64 = 5 * 60 * 1000;
        const HOUR: u64 = 60 * 60 * 1000;
        const SIX_HOURS: u64 = 6 * HOUR;

        let query = QueryConfig::new("bucketed".into()).with_aggregations(vec![
            AggregationReference::new(11, Some(73)).with_temporal_level("count", FIVE_MINUTES),
            AggregationReference::new(12, Some(7)).with_temporal_level("count", HOUR),
            AggregationReference::new(13, Some(2)).with_temporal_level("count", SIX_HOURS),
        ]);
        let hour_reference = query
            .aggregations
            .iter()
            .find(|reference| reference.temporal_level_ms == Some(HOUR))
            .unwrap();

        let partial = bucketed_output_temporal_cover(
            &query,
            hour_reference,
            HOUR,
            FIVE_MINUTES,
            SIX_HOURS + FIVE_MINUTES,
        )
        .unwrap()
        .unwrap();
        assert_eq!(partial.first().unwrap().start_ms, FIVE_MINUTES);
        assert_eq!(partial.last().unwrap().end_ms, SIX_HOURS + FIVE_MINUTES);
        assert!(partial
            .iter()
            .any(|segment| segment.window_ms == FIVE_MINUTES));
        assert!(partial.iter().any(|segment| segment.window_ms == HOUR));
        assert!(partial.iter().all(|segment| segment.window_ms <= HOUR));
        assert!(partial
            .windows(2)
            .all(|pair| pair[0].end_ms == pair[1].start_ms));

        let aligned = bucketed_output_temporal_cover(&query, hour_reference, HOUR, 0, SIX_HOURS)
            .unwrap()
            .unwrap();
        assert_eq!(aligned.len(), 6);
        assert!(aligned.iter().all(|segment| segment.window_ms == HOUR));
    }

    #[test]
    fn one_minute_rolling_count_uses_exact_hierarchical_boundaries() {
        const MINUTE_ID: u64 = 903;
        const FIVE_MINUTE_ID: u64 = 904;
        const MINUTE: u64 = 60_000;
        const FIVE_MINUTES: u64 = 5 * MINUTE;
        const HOUR: u64 = 60 * MINUTE;
        const END: u64 = 1_704_175_260_000; // 2024-01-02 06:01:00 UTC
        const START: u64 = END - HOUR;
        const TIME: f64 = END as f64 / 1000.0;

        let query = "SELECT count(*) AS total_updates FROM bgp_updates \
                     WHERE timestamp >= '2024-01-02 05:01:00' \
                     AND timestamp < '2024-01-02 06:01:00'";
        let table = Table::new(
            "bgp_updates".into(),
            "timestamp".into(),
            HashSet::new(),
            HashSet::new(),
        );
        let make_config = |aggregation_id, width| AggregationConfig {
            aggregation_id,
            aggregation_type: AggregationType::MultipleSum,
            aggregation_sub_type: "count".into(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::empty(),
            aggregated_labels: KeyByLabelNames::empty(),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: width,
            slide_interval_ms: width,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: String::new(),
            spatial_filter_normalized: String::new(),
            metric: "bgp_updates.__event_count__".into(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some("bgp_updates".into()),
            value_column: Some("__event_count__".into()),
        };
        let streaming = Arc::new(StreamingConfig::new(HashMap::from([
            (MINUTE_ID, make_config(MINUTE_ID, MINUTE)),
            (FIVE_MINUTE_ID, make_config(FIVE_MINUTE_ID, FIVE_MINUTES)),
        ])));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table])),
                query_configs: vec![QueryConfig::new(query.into())
                    .add_aggregation(
                        AggregationReference::new(MINUTE_ID, None)
                            .with_temporal_level("q001-count", MINUTE),
                    )
                    .add_aggregation(
                        AggregationReference::new(FIVE_MINUTE_ID, None)
                            .with_temporal_level("q001-count", FIVE_MINUTES),
                    )],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            MINUTE,
            QueryLanguage::sql,
        );

        // Both levels contain the same logical events. The temporal cover must
        // select four one-minute panes, eleven five-minute panes, then one
        // one-minute pane. Reading a rounded [05:00, 06:00) interval would
        // produce a deliberately different value.
        for pane_start in (START..END).step_by(MINUTE as usize) {
            let mut value = MultipleSumAccumulator::new();
            value.update(KeyByLabelValues::new(), 1.0);
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(pane_start, pane_start + MINUTE, None, MINUTE_ID),
                    Box::new(value),
                )
                .unwrap();
        }
        let aligned_start = START - START % FIVE_MINUTES;
        let aligned_end = END - END % FIVE_MINUTES;
        for pane_start in (aligned_start..aligned_end).step_by(FIVE_MINUTES as usize) {
            let mut value = MultipleSumAccumulator::new();
            value.update(KeyByLabelValues::new(), 5.0);
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(
                        pane_start,
                        pane_start + FIVE_MINUTES,
                        None,
                        FIVE_MINUTE_ID,
                    ),
                    Box::new(value),
                )
                .unwrap();
        }

        let context = engine
            .build_query_execution_context_sql(query.into(), TIME)
            .expect("q001 should resolve to its temporal hierarchy");
        let cover = context
            .store_plan
            .values_temporal_cover
            .as_ref()
            .expect("q001 should retain both temporal levels");
        assert_eq!(cover.first().unwrap().start_ms, START);
        assert_eq!(cover.last().unwrap().end_ms, END);

        let (_, result) = engine.handle_query_sql(query.into(), TIME).unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected scalar vector")
        };
        assert_eq!(vector.values.len(), 1);
        assert_eq!(vector.values[0].value, 60.0);
    }

    #[test]
    fn bucketed_hourly_count_merges_physical_panes_without_leading_range_leak() {
        const FINE_ID: u64 = 901;
        const HOUR_ID: u64 = 902;
        const TIME: f64 = 1_704_240_000.0;
        let query = "SELECT toStartOfHour(timestamp) AS hour, count(*) AS cnt \
                     FROM bgp_updates WHERE prefix = 'p1' \
                     AND timestamp >= '2024-01-02 00:05:00' \
                     AND timestamp < '2024-01-02 01:05:00' GROUP BY hour ORDER BY hour";
        let table = Table::new(
            "bgp_updates".into(),
            "timestamp".into(),
            HashSet::new(),
            HashSet::from(["prefix".into()]),
        );
        let schema = SQLSchema::new(vec![table]);
        let aggregation = AggregationConfig {
            aggregation_id: FINE_ID,
            aggregation_type: AggregationType::MultipleSum,
            aggregation_sub_type: "count".into(),
            parameters: HashMap::new(),
            // Predicate sharing lifts the bounded resource predicate into
            // this outer group. The query must read p1 without accidentally
            // merging the neighboring p2 state into each logical hour.
            grouping_labels: KeyByLabelNames::new(vec!["prefix".into()]),
            aggregated_labels: KeyByLabelNames::empty(),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 300_000,
            slide_interval_ms: 300_000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: String::new(),
            spatial_filter_normalized: String::new(),
            metric: "bgp_updates".into(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some("bgp_updates".into()),
            value_column: None,
        };
        let hour_aggregation = AggregationConfig {
            aggregation_id: HOUR_ID,
            window_size_ms: 3_600_000,
            slide_interval_ms: 3_600_000,
            ..aggregation.clone()
        };
        let streaming = Arc::new(StreamingConfig::new(HashMap::from([
            (FINE_ID, aggregation),
            (HOUR_ID, hour_aggregation),
        ])));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(schema.clone()),
                query_configs: vec![QueryConfig::new(query.into()).with_aggregations(vec![
                    AggregationReference::new(FINE_ID, None).with_temporal_level("count", 300_000),
                    AggregationReference::new(HOUR_ID, None)
                        .with_temporal_level("count", 3_600_000),
                ])],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );
        let statements = Parser::parse_sql(&GenericDialect {}, query).unwrap();
        let bucketed = SQLPatternParser::new(&schema, TIME)
            .parse_bucketed_countif_query(&statements)
            .unwrap();
        let end = engine.align_end_timestamp_sql(SimpleEngine::convert_query_time_to_data_time(
            bucketed.time_info.get_start() + bucketed.time_info.get_duration(),
        ));
        let start = end - (bucketed.time_info.get_duration() * 1000.0).round() as u64;
        for pane in 0..12 {
            let pane_start = start + pane * 300_000;
            let mut sums = MultipleSumAccumulator::new();
            sums.update(KeyByLabelValues::new(), (pane + 1) as f64);
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(
                        pane_start,
                        pane_start + 300_000,
                        Some(KeyByLabelValues::new_with_labels(vec!["p1".into()])),
                        FINE_ID,
                    ),
                    Box::new(sums),
                )
                .unwrap();

            let mut neighboring_resource = MultipleSumAccumulator::new();
            neighboring_resource.update(KeyByLabelValues::new(), 1_000.0);
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(
                        pane_start,
                        pane_start + 300_000,
                        Some(KeyByLabelValues::new_with_labels(vec!["p2".into()])),
                        FINE_ID,
                    ),
                    Box::new(neighboring_resource),
                )
                .unwrap();
        }

        let (_, result) = engine.handle_query_sql(query.into(), TIME).unwrap();
        let QueryResult::Matrix(matrix) = result else {
            panic!("expected hourly matrix")
        };
        assert_eq!(matrix.values.len(), 1);
        assert_eq!(matrix.values[0].samples.len(), 2);
        // 00:05-01:00 contains panes 1 through 11; 01:00-01:05 is pane 12.
        assert_eq!(matrix.values[0].samples[0].value, 66.0);
        assert_eq!(matrix.values[0].samples[1].value, 12.0);
    }

    #[test]
    fn grouped_multiplesum_returns_every_key_and_value() {
        const ID: u64 = 902;
        const TIME: f64 = 1_704_240_000.0;
        let query = "SELECT operation, count(*) AS cnt FROM bgp_updates \
                     WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
                     GROUP BY operation ORDER BY cnt DESC";
        let labels = ["operation"].into_iter().map(str::to_string).collect();
        let table = Table::new(
            "bgp_updates".into(),
            "timestamp".into(),
            HashSet::new(),
            labels,
        );
        let aggregation = AggregationConfig {
            aggregation_id: ID,
            aggregation_type: AggregationType::MultipleSum,
            aggregation_sub_type: "count".into(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::empty(),
            aggregated_labels: KeyByLabelNames::new(vec!["operation".into()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 86_400_000,
            slide_interval_ms: 86_400_000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: String::new(),
            spatial_filter_normalized: String::new(),
            metric: "bgp_updates".into(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some("bgp_updates".into()),
            value_column: None,
        };
        let mut configs = HashMap::new();
        configs.insert(ID, aggregation);
        let streaming = Arc::new(StreamingConfig::new(configs));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table])),
                query_configs: vec![QueryConfig::new(query.into())
                    .add_aggregation(AggregationReference::new(ID, None))],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );
        let context = engine
            .build_query_execution_context_sql(query.into(), TIME)
            .unwrap();
        let window = &context.store_plan.values_query;
        let midpoint = window.start_timestamp + (window.end_timestamp - window.start_timestamp) / 2;
        let mut first = MultipleSumAccumulator::new();
        first.update(KeyByLabelValues::new_with_labels(vec!["A".into()]), 10.0);
        first.update(KeyByLabelValues::new_with_labels(vec!["W".into()]), 2.0);
        let mut second = MultipleSumAccumulator::new();
        second.update(KeyByLabelValues::new_with_labels(vec!["A".into()]), 7.0);
        second.update(KeyByLabelValues::new_with_labels(vec!["W".into()]), 3.0);
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(window.start_timestamp, midpoint, None, ID),
                Box::new(first),
            )
            .unwrap();
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(midpoint, window.end_timestamp, None, ID),
                Box::new(second),
            )
            .unwrap();
        let (_, result) = engine.handle_query_sql(query.into(), TIME).unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        let rows = vector.values;
        assert_eq!(rows.len(), 2);
        let actual: HashMap<String, f64> = rows
            .into_iter()
            .map(|row| (row.labels.labels[0].clone(), row.value))
            .collect();
        assert_eq!(actual.get("A"), Some(&17.0));
        assert_eq!(actual.get("W"), Some(&5.0));
    }

    #[test]
    fn fused_exact_multi_count_applies_having_before_materialization() {
        const ANN_ID: u64 = 903;
        const WITH_ID: u64 = 904;
        const TIME: f64 = 1_704_240_000.0;
        let query = "SELECT prefix, countIf(operation = 'A') AS ann_cnt, \
                     countIf(operation = 'W') AS with_cnt FROM bgp_updates \
                     WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
                     GROUP BY prefix HAVING ann_cnt > 0 AND with_cnt > 0 \
                     ORDER BY (ann_cnt + with_cnt) DESC LIMIT 2";
        let matched =
            sql_utilities::ast_matching::pattern_rewrites::parse_multi_aggregate_query(query)
                .unwrap();
        let surrogates =
            sql_utilities::ast_matching::pattern_rewrites::build_multi_aggregate_surrogates(
                &matched,
            );
        assert_eq!(surrogates.len(), 2);

        let labels = ["operation", "prefix"]
            .into_iter()
            .map(str::to_string)
            .collect();
        let table = Table::new(
            "bgp_updates".into(),
            "timestamp".into(),
            HashSet::new(),
            labels,
        );
        let aggregation = |id, filter: &str| AggregationConfig {
            aggregation_id: id,
            aggregation_type: AggregationType::MultipleSum,
            aggregation_sub_type: "count".into(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::empty(),
            aggregated_labels: KeyByLabelNames::new(vec!["prefix".into()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 86_400_000,
            slide_interval_ms: 86_400_000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: filter.into(),
            spatial_filter_normalized: filter.into(),
            metric: "bgp_updates".into(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some("bgp_updates".into()),
            value_column: None,
        };
        let configs = HashMap::from([
            (ANN_ID, aggregation(ANN_ID, "operation = 'A'")),
            (WITH_ID, aggregation(WITH_ID, "operation = 'W'")),
        ]);
        let streaming = Arc::new(StreamingConfig::new(configs));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table])),
                query_configs: vec![
                    QueryConfig::new(surrogates[0].clone())
                        .add_aggregation(AggregationReference::new(ANN_ID, None)),
                    QueryConfig::new(surrogates[1].clone())
                        .add_aggregation(AggregationReference::new(WITH_ID, None)),
                ],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );

        let context = engine
            .build_query_execution_context_sql(surrogates[0].clone(), TIME)
            .unwrap();
        let window = &context.store_plan.values_query;
        let midpoint = window.start_timestamp + (window.end_timestamp - window.start_timestamp) / 2;
        let key = |value: &str| KeyByLabelValues::new_with_labels(vec![value.into()]);
        for (start, end, ann, with) in [
            (
                window.start_timestamp,
                midpoint,
                vec![("p1", 7.0), ("p2", 9.0), ("p3", 4.0)],
                vec![("p1", 2.0), ("p3", 3.0), ("p4", 8.0)],
            ),
            (
                midpoint,
                window.end_timestamp,
                vec![("p1", 3.0), ("p3", 1.0)],
                vec![("p1", 1.0), ("p3", 1.0)],
            ),
        ] {
            for (id, rows) in [(ANN_ID, ann), (WITH_ID, with)] {
                let mut state = MultipleSumAccumulator::new();
                for (prefix, value) in rows {
                    state.update(key(prefix), value);
                }
                store
                    .insert_precomputed_output(
                        PrecomputedOutput::new(start, end, None, id),
                        Box::new(state),
                    )
                    .unwrap();
            }
        }

        LAST_FUSED_MULTISUM_ROWS_AFTER_HAVING.store(0, std::sync::atomic::Ordering::Relaxed);
        LAST_FUSED_MULTISUM_ANCHOR_GROUPS.store(0, std::sync::atomic::Ordering::Relaxed);
        LAST_FUSED_MULTISUM_NON_ANCHOR_KEY_CLONES.store(0, std::sync::atomic::Ordering::Relaxed);
        let (_, result) = engine.handle_query_sql(query.into(), TIME).unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        assert_eq!(
            LAST_FUSED_MULTISUM_ROWS_AFTER_HAVING.load(std::sync::atomic::Ordering::Relaxed),
            2
        );
        // The withdrawal branch is the legacy join anchor. p2 exists only
        // in announcements and must never be retained; probing the
        // announcement branch uses borrowed identity keys without cloning.
        assert_eq!(
            LAST_FUSED_MULTISUM_ANCHOR_GROUPS.load(std::sync::atomic::Ordering::Relaxed),
            3
        );
        assert_eq!(
            LAST_FUSED_MULTISUM_NON_ANCHOR_KEY_CLONES.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        assert_eq!(vector.values.len(), 2);
        assert_eq!(vector.values[0].labels.labels, vec!["p1", "10"]);
        assert_eq!(vector.values[0].value, 3.0);
        assert_eq!(vector.values[1].labels.labels, vec!["p3", "5"]);
        assert_eq!(vector.values[1].value, 4.0);
    }

    #[test]
    fn candidate_first_composite_topk_supplements_full_heap_after_having() {
        const TOTAL_ID: u64 = 905;
        const ANN_ID: u64 = 906;
        const WITH_ID: u64 = 907;
        const TIME: f64 = 1_704_153_900.0;
        const PANE_START: u64 = 1_704_153_600_000;
        const PANE_END: u64 = PANE_START + 300_000;
        let query = "SELECT prefix, count(*) AS total_events, \
                     countIf(operation = 'A') AS announcements, \
                     countIf(operation = 'W') AS withdrawals FROM bgp_updates \
                     WHERE collector = 'rrc00' AND peer_asn = '64500' \
                     AND timestamp >= '2024-01-01 23:05:00' AND timestamp < '2024-01-02 00:05:00' \
                     GROUP BY prefix HAVING withdrawals > 5 AND announcements > 5 \
                     ORDER BY total_events DESC, prefix LIMIT 1";
        let matched =
            sql_utilities::ast_matching::pattern_rewrites::parse_multi_aggregate_query(query)
                .unwrap();
        let surrogates =
            sql_utilities::ast_matching::pattern_rewrites::build_multi_aggregate_surrogates(
                &matched,
            );
        assert_eq!(surrogates.len(), 3);

        let labels = ["collector", "med", "operation", "peer_asn", "prefix"]
            .into_iter()
            .map(str::to_string)
            .collect();
        let table = Table::new(
            "bgp_updates".into(),
            "timestamp".into(),
            HashSet::new(),
            labels,
        );
        let aggregation = |id, kind, filter: &str| AggregationConfig {
            aggregation_id: id,
            aggregation_type: kind,
            aggregation_sub_type: "count".into(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::new(vec!["peer_asn".into()]),
            aggregated_labels: KeyByLabelNames::new(vec!["prefix".into()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 86_400_000,
            slide_interval_ms: 86_400_000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: filter.into(),
            spatial_filter_normalized: filter.into(),
            metric: "bgp_updates".into(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some("bgp_updates".into()),
            value_column: None,
        };
        let configs = HashMap::from([
            (
                TOTAL_ID,
                aggregation(
                    TOTAL_ID,
                    AggregationType::CountMinSketchWithHeap,
                    "collector = 'rrc00' AND peer_asn IN ('64500', '64501')",
                ),
            ),
            (
                ANN_ID,
                aggregation(
                    ANN_ID,
                    AggregationType::MultipleSum,
                    "collector = 'rrc00' AND operation = 'A' AND peer_asn IN ('64500', '64501')",
                ),
            ),
            (
                WITH_ID,
                aggregation(
                    WITH_ID,
                    AggregationType::MultipleSum,
                    "collector = 'rrc00' AND operation = 'W' AND peer_asn IN ('64500', '64501')",
                ),
            ),
        ]);
        let streaming = Arc::new(StreamingConfig::new(configs));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let ranking_query = format!("{} ORDER BY total_events DESC LIMIT 1", surrogates[0]);
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table])),
                query_configs: vec![
                    QueryConfig::new(ranking_query)
                        .add_aggregation(AggregationReference::new(TOTAL_ID, None)),
                    QueryConfig::new(surrogates[1].clone())
                        .add_aggregation(AggregationReference::new(ANN_ID, None)),
                    QueryConfig::new(surrogates[2].clone())
                        .add_aggregation(AggregationReference::new(WITH_ID, None)),
                ],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );

        let key = |value: &str| KeyByLabelValues::new_with_labels(vec![value.into()]);

        // Keep only one heap entry and make that key fail HAVING. The heap is
        // already full at the requested LIMIT, so the qualifying p1 key must
        // be supplemented from the exact A/W siblings.
        let mut total = CountMinSketchWithHeapAccumulator::new(3, 4096, 1);
        for (prefix, value) in [("p1", 28.0), ("p2", 900.0)] {
            total.inner.update(prefix, value);
        }
        assert_eq!(total.get_topk_keys(), vec![key("p2")]);
        let outer = Some(KeyByLabelValues::new_with_labels(vec!["64500".into()]));
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(PANE_START, PANE_END, outer.clone(), TOTAL_ID),
                Box::new(total),
            )
            .unwrap();

        for (id, rows) in [
            (ANN_ID, vec![("p1", 20.0), ("p2", 2.0), ("p3", 10.0)]),
            (WITH_ID, vec![("p1", 8.0), ("p2", 20.0), ("p3", 7.0)]),
        ] {
            let mut state = MultipleSumAccumulator::new();
            for (prefix, value) in rows {
                state.update(key(prefix), value);
            }
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(PANE_START, PANE_END, outer.clone(), id),
                    Box::new(state),
                )
                .unwrap();
        }

        let (_, result) = engine.handle_query_sql(query.into(), TIME).unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        assert_eq!(vector.values.len(), 1);
        assert_eq!(vector.values[0].labels.labels, vec!["p1", "28", "20"]);
        assert_eq!(vector.values[0].value, 8.0);

        // A simple COUNT top-k over the same domain should reuse the exact
        // A/W siblings to re-score its bounded CMS candidate pool. The store
        // retains the original one-entry candidate heap containing p2, whose
        // CMS estimate is 900 but whose exact A/W total is 22.
        let mut rerank = CountMinSketchWithHeapAccumulator::new(3, 4096, 4);
        for (prefix, value) in [("p1", 28.0), ("p2", 900.0), ("p3", 800.0)] {
            rerank.inner.update(prefix, value);
        }
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(PANE_START, PANE_END, outer, TOTAL_ID),
                Box::new(rerank),
            )
            .unwrap();
        let simple = "SELECT prefix, count(*) AS updates FROM bgp_updates \
                      WHERE collector = 'rrc00' AND peer_asn = '64500' \
                      AND timestamp >= '2024-01-01 23:05:00' AND timestamp < '2024-01-02 00:05:00' \
                      GROUP BY prefix ORDER BY updates DESC LIMIT 1";
        let (_, exact_topk) = engine.handle_query_sql(simple.into(), TIME).unwrap();
        let QueryResult::Vector(exact_topk) = exact_topk else {
            panic!("expected vector")
        };
        assert_eq!(exact_topk.values.len(), 1);
        assert_eq!(exact_topk.values[0].labels.labels, vec!["p2"]);
        assert_eq!(exact_topk.values[0].value, 22.0);

        // If the planner already chose an exact map, this CMS-specific
        // shortcut must decline the query.  The ordinary exact path applies
        // the peer_asn outer-group constraint before ORDER BY/LIMIT; routing
        // the query through A/W partition reuse would mix peer groups.
        let exact_configs = HashMap::from([(
            TOTAL_ID,
            aggregation(
                TOTAL_ID,
                AggregationType::MultipleSum,
                "collector = 'rrc00' AND peer_asn IN ('64500', '64501')",
            ),
        )]);
        let exact_streaming = Arc::new(StreamingConfig::new(exact_configs));
        let exact_store = Arc::new(SimpleMapStore::new(
            exact_streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let exact_table = Table::new(
            "bgp_updates".into(),
            "timestamp".into(),
            HashSet::new(),
            ["collector", "med", "operation", "peer_asn", "prefix"]
                .into_iter()
                .map(str::to_string)
                .collect(),
        );
        let exact_engine = SimpleEngine::new(
            exact_store,
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![exact_table])),
                query_configs: vec![QueryConfig::new(simple.to_string())
                    .add_aggregation(AggregationReference::new(TOTAL_ID, None))],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            exact_streaming,
            60_000,
            QueryLanguage::sql,
        );
        assert!(exact_engine
            .try_execute_partition_reused_count_topk(simple, TIME)
            .is_none());

        // A different key domain with the same COUNT/top-k/filter shape must
        // not borrow prefix-keyed A/W states. This is the q034 MED-distribution
        // regression that originally exposed the overly broad dispatch rule.
        let med = "SELECT med, count(*) AS cnt FROM bgp_updates \
                   WHERE collector = 'rrc00' AND peer_asn = '64500' \
                   AND timestamp >= '2024-01-01 23:05:00' AND timestamp < '2024-01-02 00:05:00' \
                   GROUP BY med ORDER BY cnt DESC LIMIT 30";
        assert!(engine
            .try_execute_partition_reused_count_topk(med, TIME)
            .is_none());
    }

    #[test]
    fn candidate_first_composite_topk_fills_zero_score_rows_when_heap_is_empty() {
        const WITHDRAWALS_ID: u64 = 908;
        const TOTAL_ID: u64 = 909;
        const TIME: f64 = 1_704_153_900.0;
        const PANE_START: u64 = 1_704_153_600_000;
        const PANE_END: u64 = PANE_START + 300_000;
        let query = "SELECT peer_ip, peer_asn, countIf(operation = 'W') AS withdrawals, \
                     count(*) AS total FROM bgp_updates WHERE collector = 'rrc00' \
                     AND prefix = 'p1' AND timestamp >= '2024-01-01 23:05:00' \
                     AND timestamp < '2024-01-02 00:05:00' GROUP BY peer_ip, peer_asn \
                     ORDER BY withdrawals DESC LIMIT 2";
        let matched =
            sql_utilities::ast_matching::pattern_rewrites::parse_multi_aggregate_query(query)
                .unwrap();
        let surrogates =
            sql_utilities::ast_matching::pattern_rewrites::build_multi_aggregate_surrogates(
                &matched,
            );
        assert_eq!(surrogates.len(), 2);

        let labels = ["collector", "operation", "peer_asn", "peer_ip", "prefix"]
            .into_iter()
            .map(str::to_string)
            .collect();
        let table = Table::new(
            "bgp_updates".into(),
            "timestamp".into(),
            HashSet::new(),
            labels,
        );
        let aggregation = |id, kind, filter: &str| AggregationConfig {
            aggregation_id: id,
            aggregation_type: kind,
            aggregation_sub_type: "count".into(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::new(vec!["prefix".into()]),
            aggregated_labels: KeyByLabelNames::new(vec!["peer_ip".into(), "peer_asn".into()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 86_400_000,
            slide_interval_ms: 86_400_000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: filter.into(),
            spatial_filter_normalized: filter.into(),
            metric: "bgp_updates".into(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some("bgp_updates".into()),
            value_column: None,
        };
        let configs = HashMap::from([
            (
                WITHDRAWALS_ID,
                aggregation(
                    WITHDRAWALS_ID,
                    AggregationType::CountMinSketchWithHeap,
                    "collector = 'rrc00' AND operation = 'W' AND prefix IN ('p1', 'p2')",
                ),
            ),
            (
                TOTAL_ID,
                aggregation(
                    TOTAL_ID,
                    AggregationType::MultipleSum,
                    "collector = 'rrc00' AND prefix IN ('p1', 'p2')",
                ),
            ),
        ]);
        let streaming = Arc::new(StreamingConfig::new(configs));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let ranking_query = format!("{} ORDER BY withdrawals DESC LIMIT 2", surrogates[0]);
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table])),
                query_configs: vec![
                    QueryConfig::new(ranking_query)
                        .add_aggregation(AggregationReference::new(WITHDRAWALS_ID, None)),
                    QueryConfig::new(surrogates[1].clone())
                        .add_aggregation(AggregationReference::new(TOTAL_ID, None)),
                ],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );

        // Accumulator keys follow the canonical physical order
        // (peer_asn, peer_ip), while SQL asks for (peer_ip, peer_asn).
        let peers = [
            ("64500", "192.0.2.1", 0.0, 80.0),
            ("64501", "192.0.2.2", 0.0, 70.0),
            ("64502", "192.0.2.3", 0.0, 20.0),
        ];
        let mut withdrawals = CountMinSketchWithHeapAccumulator::new(3, 4096, 8);
        let mut totals = MultipleSumAccumulator::new();
        for (asn, ip, withdrawal_count, total_count) in peers {
            if withdrawal_count > 0.0 {
                withdrawals
                    .inner
                    .update(&format!("{asn};{ip}"), withdrawal_count);
            }
            totals.update(
                KeyByLabelValues::new_with_labels(vec![asn.into(), ip.into()]),
                total_count,
            );
        }
        let outer = Some(KeyByLabelValues::new_with_labels(vec!["p1".into()]));
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(PANE_START, PANE_END, outer.clone(), WITHDRAWALS_ID),
                Box::new(withdrawals),
            )
            .unwrap();
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(PANE_START, PANE_END, outer, TOTAL_ID),
                Box::new(totals),
            )
            .unwrap();

        let (output_labels, result) = engine.handle_query_sql(query.into(), TIME).unwrap();
        assert_eq!(
            output_labels.labels,
            vec!["peer_ip", "peer_asn", "withdrawals"]
        );
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        assert_eq!(vector.values.len(), 2);
        assert!(vector.values.iter().all(|row| row.labels.labels[2] == "0"));
        assert!(vector.values.iter().all(|row| matches!(
            row.labels.labels[..2],
            [ref ip, ref asn]
                if (ip == "192.0.2.1" && asn == "64500")
                    || (ip == "192.0.2.2" && asn == "64501")
                    || (ip == "192.0.2.3" && asn == "64502")
        )));
    }
}

#[cfg(test)]
mod w3_borrowed_serving_tests {
    use super::*;
    use crate::data_model::{
        AggregationConfig, AggregationReference, CleanupPolicy, InferenceConfig, PrecomputedOutput,
        QueryLanguage, StreamingConfig, WindowType,
    };
    use crate::precompute_operators::{
        MultipleArgAccumulator, MultipleSumAccumulator, SetAggregatorAccumulator,
    };
    use crate::stores::simple_map_store::SimpleMapStore;
    use crate::stores::Store;
    use promql_utilities::data_model::KeyByLabelNames;
    use sql_utilities::sqlhelper::{SQLSchema, Table};
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    const START: u64 = 1_704_153_600_000;
    const END: u64 = START + 86_400_000;
    const TIME: f64 = 1_704_240_000.0;

    fn aggregation(
        id: u64,
        kind: AggregationType,
        subtype: &str,
        metric: &str,
        grouping: Vec<&str>,
        aggregated: Vec<&str>,
    ) -> AggregationConfig {
        AggregationConfig {
            aggregation_id: id,
            aggregation_type: kind,
            aggregation_sub_type: subtype.into(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::new(
                grouping.into_iter().map(str::to_string).collect(),
            ),
            aggregated_labels: KeyByLabelNames::new(
                aggregated.into_iter().map(str::to_string).collect(),
            ),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 86_400_000,
            slide_interval_ms: 86_400_000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: String::new(),
            spatial_filter_normalized: String::new(),
            metric: metric.into(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some(metric.into()),
            value_column: None,
        }
    }

    fn table(name: &str, values: &[&str], labels: &[&str]) -> Table {
        Table::new(
            name.into(),
            "timestamp".into(),
            values.iter().map(|v| (*v).to_string()).collect(),
            labels.iter().map(|v| (*v).to_string()).collect(),
        )
    }

    #[test]
    fn predicate_shared_exact_topk_filters_outer_resource_before_ranking() {
        const ID: u64 = 969;
        let query = "SELECT prefix, count(*) AS updates FROM bgp \
                     WHERE peer_asn = '44393' \
                     AND timestamp >= '2024-01-02 00:00:00' \
                     AND timestamp < '2024-01-03 00:00:00' \
                     GROUP BY prefix ORDER BY updates DESC LIMIT 2";
        let mut config = aggregation(
            ID,
            AggregationType::MultipleSum,
            "count",
            "bgp",
            vec!["peer_asn"],
            vec!["prefix"],
        );
        config.spatial_filter = "peer_asn IN ('44393', '49673')".into();
        config.spatial_filter_normalized = config.spatial_filter.clone();
        let streaming = Arc::new(StreamingConfig::new(HashMap::from([(ID, config)])));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table(
                    "bgp",
                    &[],
                    &["peer_asn", "prefix"],
                )])),
                query_configs: vec![QueryConfig::new(query.into())
                    .add_aggregation(AggregationReference::new(ID, None))],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );

        let mut requested_peer = MultipleSumAccumulator::new();
        requested_peer.update(KeyByLabelValues::new_with_labels(vec!["p1".into()]), 100.0);
        requested_peer.update(KeyByLabelValues::new_with_labels(vec!["p2".into()]), 80.0);
        requested_peer.update(KeyByLabelValues::new_with_labels(vec!["p3".into()]), 20.0);
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(
                    START,
                    END,
                    Some(KeyByLabelValues::new_with_labels(vec!["44393".into()])),
                    ID,
                ),
                Box::new(requested_peer),
            )
            .unwrap();

        let mut other_peer = MultipleSumAccumulator::new();
        other_peer.update(
            KeyByLabelValues::new_with_labels(vec!["wrong1".into()]),
            10_000.0,
        );
        other_peer.update(
            KeyByLabelValues::new_with_labels(vec!["wrong2".into()]),
            9_000.0,
        );
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(
                    START,
                    END,
                    Some(KeyByLabelValues::new_with_labels(vec!["49673".into()])),
                    ID,
                ),
                Box::new(other_peer),
            )
            .unwrap();

        let (_, result) = engine.handle_query_sql(query.into(), TIME).unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        assert_eq!(vector.values.len(), 2);
        assert_eq!(vector.values[0].labels.labels, vec!["p1"]);
        assert_eq!(vector.values[0].value, 100.0);
        assert_eq!(vector.values[1].labels.labels, vec!["p2"]);
        assert_eq!(vector.values[1].value, 80.0);
    }

    #[test]
    fn argmax_limit_reads_borrowed_state_and_copies_only_output_rows() {
        const ID: u64 = 970;
        let query = "SELECT prefix, argMax(operation, timestamp) AS last_operation \
                     FROM derived_value_operation_bgp_updates \
                     WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
                     GROUP BY prefix LIMIT 3";
        let config = aggregation(
            ID,
            AggregationType::MultipleArg,
            "argmax",
            "derived_value_operation_bgp_updates",
            vec![],
            vec!["prefix"],
        );
        let streaming = Arc::new(StreamingConfig::new(HashMap::from([(ID, config)])));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table(
                    "derived_value_operation_bgp_updates",
                    &["operation"],
                    &["prefix"],
                )])),
                query_configs: vec![QueryConfig::new(query.into())
                    .add_aggregation(AggregationReference::new(ID, None))],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );
        let one_third = START + (END - START) / 3;
        let two_thirds = START + 2 * (END - START) / 3;
        let mut first = MultipleArgAccumulator::new_argmax();
        first.update(
            KeyByLabelValues::new_with_labels(vec!["first_wins".into()]),
            500.0,
            "A".into(),
        );
        first.update(
            KeyByLabelValues::new_with_labels(vec!["later_wins".into()]),
            100.0,
            "W".into(),
        );
        let mut second = MultipleArgAccumulator::new_argmax();
        second.update(
            KeyByLabelValues::new_with_labels(vec!["first_wins".into()]),
            200.0,
            "W".into(),
        );
        second.update(
            KeyByLabelValues::new_with_labels(vec!["later_wins".into()]),
            700.0,
            "A".into(),
        );
        second.update(
            KeyByLabelValues::new_with_labels(vec!["later_only".into()]),
            300.0,
            "W".into(),
        );
        let mut third = MultipleArgAccumulator::new_argmax();
        third.update(
            KeyByLabelValues::new_with_labels(vec!["first_wins".into()]),
            400.0,
            "W".into(),
        );
        third.update(
            KeyByLabelValues::new_with_labels(vec!["later_wins".into()]),
            600.0,
            "W".into(),
        );
        third.update(
            KeyByLabelValues::new_with_labels(vec!["later_only".into()]),
            800.0,
            "A".into(),
        );
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(START, one_third, None, ID),
                Box::new(first),
            )
            .unwrap();
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(one_third, two_thirds, None, ID),
                Box::new(second),
            )
            .unwrap();
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(two_thirds, END, None, ID),
                Box::new(third),
            )
            .unwrap();
        let (_, result) = engine.handle_arg_agg_sql(query, TIME).unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        assert_eq!(vector.values.len(), 3);
        assert!(vector.values.iter().all(|row| row.labels.labels.len() == 2));
        let actual: HashMap<_, _> = vector
            .values
            .iter()
            .map(|row| (row.labels.labels[0].as_str(), row.labels.labels[1].as_str()))
            .collect();
        assert_eq!(actual.get("first_wins"), Some(&"A"));
        assert_eq!(actual.get("later_wins"), Some(&"A"));
        assert_eq!(actual.get("later_only"), Some(&"A"));
    }

    #[test]
    fn argmax_and_max_timestamp_share_one_exact_state_read() {
        const ID: u64 = 975;
        let query = "SELECT prefix, argMax(operation, timestamp) AS last_operation, \
                     max(timestamp) AS last_seen FROM bgp_updates \
                     WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
                     GROUP BY prefix ORDER BY prefix ASC LIMIT 2";
        let matched =
            sql_utilities::ast_matching::pattern_rewrites::parse_multi_aggregate_query(query)
                .unwrap();
        let surrogates =
            sql_utilities::ast_matching::pattern_rewrites::build_multi_aggregate_surrogates(
                &matched,
            );
        let schema = SQLSchema::new(vec![
            table("bgp_updates", &[], &["operation", "prefix"]),
            table(
                "derived_value_arg_operation_bgp_updates",
                &["operation"],
                &["prefix"],
            ),
        ]);
        let arg_query = sql_utilities::ast_matching::pattern_rewrites::rewrite_arg_agg_query(
            &surrogates[0],
            &schema,
        )
        .unwrap();
        let config = aggregation(
            ID,
            AggregationType::MultipleArg,
            "argmax",
            "derived_value_arg_operation_bgp_updates",
            vec![],
            vec!["prefix"],
        );
        let streaming = Arc::new(StreamingConfig::new(HashMap::from([(ID, config)])));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(schema),
                // Deliberately register no max(timestamp) state. The result
                // must come from MultipleArg's stored comparison timestamp.
                query_configs: vec![QueryConfig::new(arg_query)
                    .add_aggregation(AggregationReference::new(ID, None))],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );
        let mut arg = MultipleArgAccumulator::new_argmax();
        for (prefix, timestamp, operation) in
            [("p3", 300.0, "A"), ("p1", 100.0, "W"), ("p2", 200.0, "A")]
        {
            arg.update(
                KeyByLabelValues::new_with_labels(vec![prefix.into()]),
                timestamp,
                operation.into(),
            );
        }
        store
            .insert_precomputed_output(PrecomputedOutput::new(START, END, None, ID), Box::new(arg))
            .unwrap();

        let (_, result) = engine.handle_query_sql(query.into(), TIME).unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        assert_eq!(vector.values.len(), 2);
        assert_eq!(vector.values[0].labels.labels, vec!["p1", "W", "100"]);
        assert_eq!(vector.values[1].labels.labels, vec!["p2", "A", "200"]);
    }

    #[test]
    fn argmax_multi_pane_preserves_global_as_path_winner() {
        const ID: u64 = 974;
        let query = "SELECT prefix, argMax(as_path, timestamp) AS latest_path \
                     FROM derived_value_arg_as_path_bgp \
                     WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
                     GROUP BY prefix LIMIT 2";
        let config = aggregation(
            ID,
            AggregationType::MultipleArg,
            "argmax",
            "derived_value_arg_as_path_bgp",
            vec![],
            vec!["prefix"],
        );
        let streaming = Arc::new(StreamingConfig::new(HashMap::from([(ID, config)])));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table(
                    "derived_value_arg_as_path_bgp",
                    &["as_path"],
                    &["prefix"],
                )])),
                query_configs: vec![QueryConfig::new(query.into())
                    .add_aggregation(AggregationReference::new(ID, None))],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );
        let mid = START + (END - START) / 2;
        let mut first = MultipleArgAccumulator::new_argmax();
        first.update(
            KeyByLabelValues::new_with_labels(vec!["p1".into()]),
            100.0,
            "64500 64501".into(),
        );
        let mut later = MultipleArgAccumulator::new_argmax();
        later.update(
            KeyByLabelValues::new_with_labels(vec!["p1".into()]),
            200.0,
            "64500 64502".into(),
        );
        later.update(
            KeyByLabelValues::new_with_labels(vec!["p2".into()]),
            150.0,
            "64510 64511".into(),
        );
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(START, mid, None, ID),
                Box::new(first),
            )
            .unwrap();
        store
            .insert_precomputed_output(PrecomputedOutput::new(mid, END, None, ID), Box::new(later))
            .unwrap();
        let (_, result) = engine.handle_arg_agg_sql(query, TIME).unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        let actual: HashMap<_, _> = vector
            .values
            .iter()
            .map(|row| (row.labels.labels[0].as_str(), row.labels.labels[1].as_str()))
            .collect();
        assert_eq!(actual.get("p1"), Some(&"64500 64502"));
        assert_eq!(actual.get("p2"), Some(&"64510 64511"));
    }

    #[test]
    fn argmax_hierarchy_uses_fine_boundary_panes_instead_of_future_coarse_data() {
        const MINUTE_ID: u64 = 976;
        const FIVE_MINUTE_ID: u64 = 977;
        const MINUTE: u64 = 60_000;
        const FIVE_MINUTES: u64 = 5 * MINUTE;
        let end = START + 2 * MINUTE;
        let query = "SELECT prefix, argMax(operation, timestamp) AS last_operation \
                     FROM derived_value_operation_bgp_updates \
                     WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-02 00:02:00' \
                     GROUP BY prefix LIMIT 1";
        let mut minute = aggregation(
            MINUTE_ID,
            AggregationType::MultipleArg,
            "argmax",
            "derived_value_operation_bgp_updates",
            vec![],
            vec!["prefix"],
        );
        minute.window_size_ms = MINUTE;
        minute.slide_interval_ms = MINUTE;
        let mut five_minute = minute.clone();
        five_minute.aggregation_id = FIVE_MINUTE_ID;
        five_minute.window_size_ms = FIVE_MINUTES;
        five_minute.slide_interval_ms = FIVE_MINUTES;
        let streaming = Arc::new(StreamingConfig::new(HashMap::from([
            (MINUTE_ID, minute),
            (FIVE_MINUTE_ID, five_minute),
        ])));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table(
                    "derived_value_operation_bgp_updates",
                    &["operation"],
                    &["prefix"],
                )])),
                // Put the coarse level first to reproduce the old bug: the
                // specialized handler used only aggregations.first().
                query_configs: vec![QueryConfig::new(query.into())
                    .add_aggregation(
                        AggregationReference::new(FIVE_MINUTE_ID, None)
                            .with_temporal_level("q139-argmax", FIVE_MINUTES),
                    )
                    .add_aggregation(
                        AggregationReference::new(MINUTE_ID, None)
                            .with_temporal_level("q139-argmax", MINUTE),
                    )],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            FIVE_MINUTES,
            QueryLanguage::sql,
        );

        let key = KeyByLabelValues::new_with_labels(vec!["p1".into()]);
        for (pane_start, timestamp, operation) in
            [(START, 100.0, "A"), (START + MINUTE, 200.0, "W")]
        {
            let mut value = MultipleArgAccumulator::new_argmax();
            value.update(key.clone(), timestamp, operation.into());
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(pane_start, pane_start + MINUTE, None, MINUTE_ID),
                    Box::new(value),
                )
                .unwrap();
        }
        let mut coarse = MultipleArgAccumulator::new_argmax();
        coarse.update(key, 400.0, "FUTURE".into());
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(START, START + FIVE_MINUTES, None, FIVE_MINUTE_ID),
                Box::new(coarse),
            )
            .unwrap();

        let (_, result) = engine
            .handle_arg_agg_sql(query, end as f64 / 1000.0)
            .unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        assert_eq!(vector.values.len(), 1);
        assert_eq!(vector.values[0].labels.labels, vec!["p1", "W"]);
    }

    #[test]
    fn fused_exact_set_cardinality_and_array_streams_having_topk() {
        const CARD_ID: u64 = 981;
        const ARRAY_ID: u64 = 982;
        let query = "SELECT prefix, uniqExact(origin) AS distinct_origins, \
                     groupArray(DISTINCT origin) AS origins FROM bgp_updates \
                     WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
                     GROUP BY prefix HAVING distinct_origins >= 3 \
                     ORDER BY distinct_origins DESC LIMIT 2";
        let matched = parse_multi_aggregate_query(query).unwrap();
        let surrogates = build_multi_aggregate_surrogates(&matched);
        assert_eq!(surrogates.len(), 2);
        let group_array_idx = matched
            .aggregate_exprs
            .iter()
            .position(|expr| SimpleEngine::is_group_array_distinct_expr(expr))
            .unwrap();
        let cardinality_idx = 1 - group_array_idx;

        let card_config = aggregation(
            CARD_ID,
            AggregationType::SetAggregator,
            "",
            "bgp_updates",
            vec!["prefix"],
            vec!["origin"],
        );
        let array_config = aggregation(
            ARRAY_ID,
            AggregationType::SetAggregator,
            "",
            "bgp_updates",
            vec!["prefix"],
            vec!["origin"],
        );
        let streaming = Arc::new(StreamingConfig::new(HashMap::from([
            (CARD_ID, card_config),
            (ARRAY_ID, array_config),
        ])));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table(
                    "bgp_updates",
                    &[],
                    &["prefix", "origin"],
                )])),
                query_configs: vec![
                    QueryConfig::new(surrogates[cardinality_idx].clone())
                        .add_aggregation(AggregationReference::new(CARD_ID, None)),
                    QueryConfig::new(surrogates[group_array_idx].clone())
                        .add_aggregation(AggregationReference::new(ARRAY_ID, None)),
                ],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );

        let mid = START + (END - START) / 2;
        let panes = [
            (START, mid, "p4", vec!["a", "b", "b"]),
            (mid, END, "p4", vec!["c", "d"]),
            (START, mid, "p3", vec!["a", "b"]),
            (mid, END, "p3", vec!["b", "c"]),
            (START, mid, "p2", vec!["a", "a"]),
            (mid, END, "p2", vec!["b"]),
            (START, END, "p1", vec!["a"]),
        ];
        for (start, end, prefix, origins) in panes {
            for id in [CARD_ID, ARRAY_ID] {
                let mut set = SetAggregatorAccumulator::new();
                for origin in &origins {
                    set.add_key(KeyByLabelValues::new_with_labels(vec![(*origin).into()]));
                }
                store
                    .insert_precomputed_output(
                        PrecomputedOutput::new(
                            start,
                            end,
                            Some(KeyByLabelValues::new_with_labels(vec![prefix.into()])),
                            id,
                        ),
                        Box::new(set),
                    )
                    .unwrap();
            }
        }

        SetAggregatorAccumulator::reset_deep_clone_count();
        LAST_FUSED_SET_GROUPS_VISITED.store(0, AtomicOrdering::Relaxed);
        LAST_FUSED_SET_ROWS_MATERIALIZED.store(0, AtomicOrdering::Relaxed);
        LAST_FUSED_SET_MEMBER_STRINGS_COPIED.store(0, AtomicOrdering::Relaxed);
        let direct = engine
            .execute_store_query(&StoreQueryParams {
                metric: "bgp_updates".into(),
                aggregation_id: ARRAY_ID,
                start_timestamp: START,
                end_timestamp: END,
                is_exact_query: false,
            })
            .unwrap();
        assert_eq!(
            direct.len(),
            4,
            "direct store query must expose four groups"
        );
        let (_, result) = engine
            .try_execute_fused_exact_set_topk(&matched, &surrogates, TIME)
            .expect("q116 shape must use fused exact-set path");
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        assert_eq!(vector.values.len(), 2);
        assert_eq!(
            LAST_FUSED_SET_GROUPS_VISITED.load(AtomicOrdering::Relaxed),
            4
        );
        assert_eq!(
            LAST_FUSED_SET_ROWS_MATERIALIZED.load(AtomicOrdering::Relaxed),
            2
        );
        assert_eq!(
            LAST_FUSED_SET_MEMBER_STRINGS_COPIED.load(AtomicOrdering::Relaxed),
            7
        );
        assert_eq!(SetAggregatorAccumulator::deep_clone_count(), 0);

        let rows: HashMap<_, _> = vector
            .values
            .into_iter()
            .map(|row| {
                (
                    row.labels.labels[0].clone(),
                    (
                        row.labels.labels[1].parse::<usize>().unwrap(),
                        row.labels.labels[2].clone(),
                    ),
                )
            })
            .collect();
        assert_eq!(rows["p4"].0, 4);
        assert_eq!(rows["p3"].0, 3);
        assert_eq!(rows["p4"].1, "['a','b','c','d']");
        assert_eq!(rows["p3"].1, "['a','b','c']");
        assert!(!rows.contains_key("p2"), "HAVING must run before retention");
    }

    #[test]
    fn correlated_anti_join_streams_multiplesum_outer_with_one_membership_index() {
        const OUTER: u64 = 971;
        const INNER: u64 = 972;
        let query = "SELECT prefix, count(*) AS withdrawals FROM bgp_updates \
                     WHERE operation = 'W' AND timestamp >= '2024-01-02 00:00:00' \
                     AND timestamp < '2024-01-03 00:00:00' AND prefix NOT IN ( \
                     SELECT DISTINCT prefix FROM bgp_updates WHERE operation = 'A' \
                     AND timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00') \
                     GROUP BY prefix ORDER BY withdrawals DESC LIMIT 2";
        let matched = parse_correlated_in_subquery_query(query).unwrap();
        let inner_surrogate = build_select_distinct_surrogate(
            &parse_select_distinct_query(&matched.inner_query).unwrap(),
        );
        let mut configs = HashMap::new();
        configs.insert(
            OUTER,
            aggregation(
                OUTER,
                AggregationType::MultipleSum,
                "count",
                "bgp_updates",
                vec![],
                vec!["prefix"],
            ),
        );
        configs.insert(
            INNER,
            aggregation(
                INNER,
                AggregationType::SetAggregator,
                "",
                "bgp_updates",
                vec![],
                vec!["prefix"],
            ),
        );
        let streaming = Arc::new(StreamingConfig::new(configs));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table(
                    "bgp_updates",
                    &[],
                    &["operation", "prefix"],
                )])),
                query_configs: vec![
                    QueryConfig::new(matched.outer_scan_query.clone())
                        .add_aggregation(AggregationReference::new(OUTER, None)),
                    QueryConfig::new(inner_surrogate)
                        .add_aggregation(AggregationReference::new(INNER, None)),
                ],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );
        let mut outer = MultipleSumAccumulator::new();
        outer.update(KeyByLabelValues::new_with_labels(vec!["p1".into()]), 10.0);
        outer.update(KeyByLabelValues::new_with_labels(vec!["p2".into()]), 7.0);
        outer.update(KeyByLabelValues::new_with_labels(vec!["p3".into()]), 3.0);
        let mut inner = SetAggregatorAccumulator::new();
        inner.add_key(KeyByLabelValues::new_with_labels(vec!["p2".into()]));
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(START, END, None, OUTER),
                Box::new(outer),
            )
            .unwrap();
        store
            .insert_precomputed_output(
                PrecomputedOutput::new(START, END, None, INNER),
                Box::new(inner),
            )
            .unwrap();
        let (_, result) = engine
            .handle_correlated_in_subquery_sql(query, TIME)
            .unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        assert_eq!(vector.values.len(), 2);
        assert_eq!(vector.values[0].labels.labels, vec!["p1"]);
        assert_eq!(vector.values[0].value, 10.0);
        assert_eq!(vector.values[1].labels.labels, vec!["p3"]);
    }

    #[test]
    fn correlated_join_with_lifted_resource_uses_generic_filter_and_projection() {
        const OUTER: u64 = 975;
        const INNER: u64 = 976;
        let query = "SELECT prefix, count(*) AS withdrawals FROM bgp_updates \
                     WHERE collector = 'rrc00' AND operation = 'W' \
                     AND timestamp >= '2024-01-02 00:00:00' \
                     AND timestamp < '2024-01-03 00:00:00' AND prefix NOT IN ( \
                     SELECT DISTINCT prefix FROM bgp_updates \
                     WHERE collector = 'rrc00' AND operation = 'A' \
                     AND timestamp >= '2024-01-02 00:00:00' \
                     AND timestamp < '2024-01-03 00:00:00') \
                     GROUP BY prefix ORDER BY withdrawals DESC LIMIT 2";
        let matched = parse_correlated_in_subquery_query(query).unwrap();
        let inner_surrogate = build_select_distinct_surrogate(
            &parse_select_distinct_query(&matched.inner_query).unwrap(),
        );
        let configs = HashMap::from([
            (
                OUTER,
                aggregation(
                    OUTER,
                    AggregationType::MultipleSum,
                    "count",
                    "bgp_updates",
                    vec!["collector"],
                    vec!["prefix"],
                ),
            ),
            (
                INNER,
                aggregation(
                    INNER,
                    AggregationType::SetAggregator,
                    "",
                    "bgp_updates",
                    vec!["collector"],
                    vec!["prefix"],
                ),
            ),
        ]);
        let streaming = Arc::new(StreamingConfig::new(configs));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table(
                    "bgp_updates",
                    &[],
                    &["collector", "operation", "prefix"],
                )])),
                query_configs: vec![
                    QueryConfig::new(matched.outer_scan_query.clone())
                        .add_aggregation(AggregationReference::new(OUTER, None)),
                    QueryConfig::new(inner_surrogate)
                        .add_aggregation(AggregationReference::new(INNER, None)),
                ],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );

        let key = |value: &str| KeyByLabelValues::new_with_labels(vec![value.into()]);
        for (collector, rows) in [
            ("rrc00", vec![("p1", 10.0), ("p2", 7.0), ("p3", 3.0)]),
            ("rrc01", vec![("other", 100.0)]),
        ] {
            let mut outer = MultipleSumAccumulator::new();
            for (prefix, value) in rows {
                outer.update(key(prefix), value);
            }
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(START, END, Some(key(collector)), OUTER),
                    Box::new(outer),
                )
                .unwrap();
        }
        for (collector, prefixes) in [("rrc00", vec!["p2"]), ("rrc01", vec!["p1"])] {
            let mut inner = SetAggregatorAccumulator::new();
            for prefix in prefixes {
                inner.add_key(key(prefix));
            }
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(START, END, Some(key(collector)), INNER),
                    Box::new(inner),
                )
                .unwrap();
        }

        let (_, result) = engine
            .handle_correlated_in_subquery_sql(query, TIME)
            .unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        assert_eq!(vector.values.len(), 2);
        assert_eq!(vector.values[0].labels.labels, vec!["p1"]);
        assert_eq!(vector.values[0].value, 10.0);
        assert_eq!(vector.values[1].labels.labels, vec!["p3"]);
        assert!(vector
            .values
            .iter()
            .all(|row| !row.labels.labels.contains(&"other".to_string())));
    }

    #[test]
    fn weekly_moas_histogram_uses_set_cardinality_without_copying_members() {
        const ID: u64 = 973;
        let query = "SELECT week_start, count(*) AS moas_prefix_count FROM ( \
                     SELECT toStartOfWeek(timestamp) AS week_start, prefix, \
                     uniqExact(origin) AS origins FROM bgp_updates \
                     WHERE operation = 'A' AND timestamp >= '2024-01-02 00:00:00' \
                     AND timestamp < '2024-01-03 00:00:00' GROUP BY week_start, prefix \
                     HAVING origins > 1) GROUP BY week_start ORDER BY week_start";
        let matched = parse_weekly_moas_histogram_query(query).unwrap();
        let surrogate = build_weekly_moas_histogram_inner_surrogate(&matched);
        let config = aggregation(
            ID,
            AggregationType::SetAggregator,
            "",
            "bgp_updates",
            vec!["week_start", "prefix"],
            vec!["origin"],
        );
        let streaming = Arc::new(StreamingConfig::new(HashMap::from([(ID, config)])));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![table(
                    "bgp_updates",
                    &[],
                    &["operation", "prefix", "origin", "week_start"],
                )])),
                query_configs: vec![QueryConfig::new(surrogate)
                    .add_aggregation(AggregationReference::new(ID, None))],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );
        for (prefix, origins) in [
            ("p1", vec!["1", "2"]),
            ("p2", vec!["1"]),
            ("p3", vec!["3", "4", "5"]),
        ] {
            let mut set = SetAggregatorAccumulator::new();
            for origin in origins {
                set.add_key(KeyByLabelValues::new_with_labels(vec![origin.into()]));
            }
            let group = KeyByLabelValues::new_with_labels(vec![prefix.into(), "2023-12-31".into()]);
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(START, END, Some(group), ID),
                    Box::new(set),
                )
                .unwrap();
        }
        let (_, result) = engine
            .handle_weekly_moas_histogram_sql(query, TIME)
            .unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        assert_eq!(vector.values.len(), 1);
        assert_eq!(vector.values[0].labels.labels, vec!["2023-12-31"]);
        assert_eq!(vector.values[0].value, 2.0);
    }

    #[test]
    #[ignore = "synthetic serving microbenchmark; run explicitly"]
    fn benchmark_old_materialization_vs_borrowed_reduction() {
        use std::time::Instant;

        const GROUPS: usize = 100_000;
        const LIMIT: usize = 200;
        let mut arg = MultipleArgAccumulator::new_argmax();
        for i in 0..GROUPS {
            arg.update(
                KeyByLabelValues::new_with_labels(vec![format!("10.0.{}.0/24", i)]),
                i as f64,
                format!("payload-{i}"),
            );
        }
        let started = Instant::now();
        let cloned = arg.clone();
        let old_rows: Vec<(Vec<String>, String)> = cloned
            .values
            .into_iter()
            .map(|(key, (_, value))| (key.labels, value))
            .collect();
        let old_arg_us = started.elapsed().as_micros();
        let started = Instant::now();
        let new_rows: Vec<(Vec<String>, String)> = arg
            .values
            .iter()
            .take(LIMIT)
            .map(|(key, (_, value))| (key.labels.clone(), value.clone()))
            .collect();
        let new_arg_us = started.elapsed().as_micros();
        assert_eq!(old_rows.len(), GROUPS);
        assert_eq!(new_rows.len(), LIMIT);
        let old_arg_payload_bytes: usize = old_rows
            .iter()
            .map(|(key, value)| key.iter().map(String::len).sum::<usize>() + value.len())
            .sum();
        let new_arg_payload_bytes: usize = new_rows
            .iter()
            .map(|(key, value)| key.iter().map(String::len).sum::<usize>() + value.len())
            .sum();

        let inner: HashSet<String> = (0..GROUPS / 2).map(|i| format!("p{i}")).collect();
        let outer: Vec<(String, f64)> = (0..GROUPS).map(|i| (format!("p{i}"), i as f64)).collect();
        let started = Instant::now();
        let old_outer_rows = outer.clone();
        let old_filtered: Vec<(String, f64)> = old_outer_rows
            .into_iter()
            .filter(|(key, _)| !inner.contains(key))
            .collect();
        let old_set_us = started.elapsed().as_micros();
        let started = Instant::now();
        let mut new_filtered = Vec::with_capacity(100);
        for (key, value) in &outer {
            if !inner.contains(key) {
                new_filtered.push((key.clone(), *value));
                if new_filtered.len() == 100 {
                    break;
                }
            }
        }
        let new_set_us = started.elapsed().as_micros();
        assert_eq!(old_filtered.len(), GROUPS / 2);
        assert_eq!(new_filtered.len(), 100);
        let old_set_payload_bytes: usize = old_filtered.iter().map(|(key, _)| key.len()).sum();
        let new_set_payload_bytes: usize = new_filtered.iter().map(|(key, _)| key.len()).sum();

        let sets: Vec<SetAggregatorAccumulator> = (0..GROUPS)
            .map(|i| {
                let mut set = SetAggregatorAccumulator::new();
                set.add_key(KeyByLabelValues::new_with_labels(vec![format!("o{i}")]));
                if i % 2 == 0 {
                    set.add_key(KeyByLabelValues::new_with_labels(vec![format!("x{i}")]));
                }
                set
            })
            .collect();
        let started = Instant::now();
        let old_moas = sets
            .iter()
            .filter(|set| {
                set.member_strings()
                    .map(ToString::to_string)
                    .collect::<HashSet<_>>()
                    .len()
                    > 1
            })
            .count();
        let old_moas_us = started.elapsed().as_micros();
        let started = Instant::now();
        let new_moas = sets.iter().filter(|set| set.len() > 1).count();
        let new_moas_us = started.elapsed().as_micros();
        assert_eq!(old_moas, new_moas);

        println!(
            "synthetic_groups={GROUPS} arg_old_us={old_arg_us} arg_new_us={new_arg_us} \
             arg_rows_old={} arg_rows_new={} set_old_us={old_set_us} set_new_us={new_set_us} \
             set_rows_old={} set_rows_new={} moas_old_us={old_moas_us} moas_new_us={new_moas_us} \
             moas_member_clones_old={} moas_member_clones_new=0 \
             arg_payload_bytes_old={old_arg_payload_bytes} arg_payload_bytes_new={new_arg_payload_bytes} \
             set_payload_bytes_old={old_set_payload_bytes} set_payload_bytes_new={new_set_payload_bytes}",
            old_rows.len(),
            new_rows.len(),
            old_filtered.len(),
            new_filtered.len(),
            sets.iter().map(SetAggregatorAccumulator::len).sum::<usize>(),
        );
    }
}

#[cfg(test)]
mod borrowed_cardinality_serving_integration_tests {
    use super::{
        AtomicOrdering, SimpleEngine, LAST_CARDINALITY_HEAP_MAX, LAST_CARDINALITY_KEY_CLONES,
    };
    use crate::data_model::{
        AggregationConfig, AggregationReference, AggregationType, CleanupPolicy, InferenceConfig,
        PrecomputedOutput, QueryConfig, QueryLanguage, SchemaConfig, StreamingConfig, WindowType,
    };
    use crate::engines::query_result::QueryResult;
    use crate::precompute_operators::set_aggregator_accumulator::SetAggregatorAccumulator;
    use crate::stores::simple_map_store::SimpleMapStore;
    use crate::stores::Store;
    use crate::KeyByLabelValues;
    use promql_utilities::data_model::KeyByLabelNames;
    use sql_utilities::sqlhelper::{SQLSchema, Table};
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    #[test]
    fn sql_exact_cardinality_streams_having_topk_across_panes() {
        const ID: u64 = 990;
        const TIME: f64 = 1_704_240_000.0;
        let query = "SELECT g, uniqExact(v) AS card FROM m WHERE \
                     timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
                     GROUP BY g HAVING card > 1 ORDER BY card DESC, g ASC LIMIT 2";
        let raw_table = Table::new(
            "m".into(),
            "timestamp".into(),
            HashSet::new(),
            ["g", "v"].into_iter().map(str::to_string).collect(),
        );
        let derived_table = Table::new(
            "derived_value_v_m".into(),
            "timestamp".into(),
            ["v"].into_iter().map(str::to_string).collect(),
            ["g"].into_iter().map(str::to_string).collect(),
        );
        let aggregation = AggregationConfig {
            aggregation_id: ID,
            aggregation_type: AggregationType::SetAggregator,
            aggregation_sub_type: String::new(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::new(vec!["g".into()]),
            aggregated_labels: KeyByLabelNames::new(vec!["v".into()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 86_400_000,
            slide_interval_ms: 86_400_000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: String::new(),
            spatial_filter_normalized: String::new(),
            metric: "derived_value_v_m".into(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some("derived_value_v_m".into()),
            value_column: Some("v".into()),
        };
        let streaming = Arc::new(StreamingConfig::new(HashMap::from([(ID, aggregation)])));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![raw_table, derived_table])),
                query_configs: vec![QueryConfig::new(
                    query.replace("FROM m", "FROM derived_value_v_m"),
                )
                .add_aggregation(AggregationReference::new(ID, None))],
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );
        let context = engine
            .build_query_execution_context_sql(query.into(), TIME)
            .unwrap();
        let window = &context.store_plan.values_query;
        let midpoint = window.start_timestamp + (window.end_timestamp - window.start_timestamp) / 2;
        for (name, cardinality) in [("z", 4), ("a", 4), ("b", 3), ("low", 1)] {
            let split = (cardinality + 1) / 2;
            let mut first = SetAggregatorAccumulator::new();
            for i in 0..split {
                first.add_key(KeyByLabelValues::new_with_labels(vec![format!("v{i}")]));
            }
            let mut second = SetAggregatorAccumulator::new();
            // Include v0 in both panes to verify cardinality is a set union,
            // not the sum of per-pane cardinalities.
            second.add_key(KeyByLabelValues::new_with_labels(vec!["v0".into()]));
            for i in split..cardinality {
                second.add_key(KeyByLabelValues::new_with_labels(vec![format!("v{i}")]));
            }
            let group = Some(KeyByLabelValues::new_with_labels(vec![name.into()]));
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(window.start_timestamp, midpoint, group.clone(), ID),
                    Box::new(first),
                )
                .unwrap();
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(midpoint, window.end_timestamp, group, ID),
                    Box::new(second),
                )
                .unwrap();
        }

        SetAggregatorAccumulator::reset_deep_clone_count();
        let (_, result) = engine.handle_query_sql(query.into(), TIME).unwrap();
        let QueryResult::Vector(vector) = result else {
            panic!("expected vector")
        };
        let actual: Vec<_> = vector
            .values
            .into_iter()
            .map(|row| (row.labels.labels, row.value))
            .collect();
        assert_eq!(
            actual,
            vec![(vec!["a".into()], 4.0), (vec!["z".into()], 4.0)]
        );
        assert_eq!(SetAggregatorAccumulator::deep_clone_count(), 0);
    }

    /// Small reproducible benchmark for the same shared exact-cardinality
    /// serving shape as q038/q066/q104. Ignored in normal CI; run explicitly
    /// with --ignored --nocapture.
    #[test]
    #[ignore]
    fn benchmark_shared_exact_cardinality_old_vs_borrowed_topk() {
        const ID: u64 = 991;
        const TIME: f64 = 1_704_240_000.0;
        const GROUPS: usize = 10_000;
        let raw_queries = [
            ("q038", "card", 30usize, true),
            ("q066", "distinct_peers", 25usize, false),
            ("q104", "peer_count", 10usize, false),
        ];
        let query = |alias: &str, limit: usize, having: bool| {
            format!(
                "SELECT g, uniqExact(v) AS {alias} FROM m WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' GROUP BY g {} ORDER BY {alias} DESC LIMIT {limit}",
                if having { format!("HAVING {alias} > 1") } else { String::new() }
            )
        };
        let raw_table = Table::new(
            "m".into(),
            "timestamp".into(),
            HashSet::new(),
            ["g", "v"].into_iter().map(str::to_string).collect(),
        );
        let derived_table = Table::new(
            "derived_value_v_m".into(),
            "timestamp".into(),
            ["v"].into_iter().map(str::to_string).collect(),
            ["g"].into_iter().map(str::to_string).collect(),
        );
        let aggregation = AggregationConfig {
            aggregation_id: ID,
            aggregation_type: AggregationType::SetAggregator,
            aggregation_sub_type: String::new(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::new(vec!["g".into()]),
            aggregated_labels: KeyByLabelNames::new(vec!["v".into()]),
            rollup_labels: KeyByLabelNames::empty(),
            original_yaml: String::new(),
            window_size_ms: 86_400_000,
            slide_interval_ms: 86_400_000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: String::new(),
            spatial_filter_normalized: String::new(),
            metric: "derived_value_v_m".into(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some("derived_value_v_m".into()),
            value_column: Some("v".into()),
        };
        let streaming = Arc::new(StreamingConfig::new(HashMap::from([(ID, aggregation)])));
        let store = Arc::new(SimpleMapStore::new(
            streaming.clone(),
            CleanupPolicy::NoCleanup,
        ));
        let configs = raw_queries
            .iter()
            .map(|(_, alias, limit, having)| {
                QueryConfig::new(
                    query(alias, *limit, *having).replace("FROM m", "FROM derived_value_v_m"),
                )
                .add_aggregation(AggregationReference::new(ID, None))
            })
            .collect();
        let engine = SimpleEngine::new(
            store.clone(),
            InferenceConfig {
                schema: SchemaConfig::SQL(SQLSchema::new(vec![raw_table, derived_table])),
                query_configs: configs,
                cleanup_policy: CleanupPolicy::NoCleanup,
            },
            streaming,
            60_000,
            QueryLanguage::sql,
        );
        let seed_query = query("card", 30, true);
        let context = engine
            .build_query_execution_context_sql(seed_query, TIME)
            .unwrap();
        let window = &context.store_plan.values_query;
        let mut state_payload_bytes = 0usize;
        for i in 0..GROUPS {
            let mut set = SetAggregatorAccumulator::new();
            for member in 0..(1 + i % 17) {
                set.add_key(KeyByLabelValues::new_with_labels(vec![format!(
                    "v{member}"
                )]));
            }
            state_payload_bytes += crate::AggregateCore::estimated_memory_bytes(&set);
            store
                .insert_precomputed_output(
                    PrecomputedOutput::new(
                        window.start_timestamp,
                        window.end_timestamp,
                        Some(KeyByLabelValues::new_with_labels(vec![format!("g{i:05}")])),
                        ID,
                    ),
                    Box::new(set),
                )
                .unwrap();
        }

        let mode = std::env::var("BGPS_CARDINALITY_BENCH_MODE").unwrap_or_else(|_| "both".into());
        let only_query = std::env::var("BGPS_CARDINALITY_BENCH_QUERY").ok();
        let max_rss_bytes = || unsafe {
            let mut usage: libc::rusage = std::mem::zeroed();
            libc::getrusage(libc::RUSAGE_SELF, &mut usage);
            // macOS reports bytes; Linux reports KiB. This evaluation runs on macOS.
            usage.ru_maxrss as u64
        };
        for (id, alias, limit, having) in raw_queries {
            if only_query.as_deref().is_some_and(|wanted| wanted != id) {
                continue;
            }
            let sql = query(alias, limit, having);
            let (ctx, post) = engine
                .build_query_execution_context_sql_with_post_processing(sql.clone(), None, TIME)
                .unwrap();
            let rss_before = max_rss_bytes();
            let mut old_result = None;
            let mut old_ms = 0.0;
            let mut old_clones = 0;
            let mut old_rss_delta = 0;
            if mode != "fast" {
                SetAggregatorAccumulator::reset_deep_clone_count();
                let old_start = std::time::Instant::now();
                let (labels, result) = engine.execute_context(ctx, false, false).unwrap();
                old_result = Some(post.apply(&labels, result));
                old_ms = old_start.elapsed().as_secs_f64() * 1000.0;
                old_clones = SetAggregatorAccumulator::deep_clone_count();
                old_rss_delta = max_rss_bytes().saturating_sub(rss_before);
            }

            let mut fast_result = None;
            let mut fast_ms = 0.0;
            let mut fast_clones = 0;
            let mut fast_rss_delta = 0;
            if mode != "old" {
                let rss_before = max_rss_bytes();
                SetAggregatorAccumulator::reset_deep_clone_count();
                let fast_start = std::time::Instant::now();
                fast_result = Some(engine.handle_query_sql(sql, TIME).unwrap().1);
                fast_ms = fast_start.elapsed().as_secs_f64() * 1000.0;
                fast_clones = SetAggregatorAccumulator::deep_clone_count();
                fast_rss_delta = max_rss_bytes().saturating_sub(rss_before);
            }
            let row_scores = |result: &QueryResult| match result {
                QueryResult::Vector(v) => v.values.iter().map(|r| r.value).collect::<Vec<_>>(),
                _ => panic!("expected vector"),
            };
            if let (Some(old), Some(fast)) = (&old_result, &fast_result) {
                assert_eq!(row_scores(old), row_scores(fast));
            }
            println!(
                "BENCH {id} mode={mode} groups={GROUPS} limit={limit} state_payload_bytes={state_payload_bytes} old_ms={old_ms:.3} fast_ms={fast_ms:.3} old_workspace_rss_delta={old_rss_delta} fast_workspace_rss_delta={fast_rss_delta} old_deep_clones={old_clones} fast_deep_clones={fast_clones} old_rows_materialized={GROUPS} fast_rows_materialized={limit} fast_heap_max={} fast_group_keys_cloned={} old_set_bytes_copied={} fast_set_bytes_copied=0",
                LAST_CARDINALITY_HEAP_MAX.load(AtomicOrdering::Relaxed),
                LAST_CARDINALITY_KEY_CLONES.load(AtomicOrdering::Relaxed),
                state_payload_bytes * old_clones as usize / GROUPS
            );
        }
    }
}
