use crate::drivers::ingest::prometheus_remote_write::DecodedSample;
use crate::precompute_engine::series_router::{SeriesRouter, WorkerMessage};
use crate::precompute_engine::worker::{
    extract_aggregated_key_from_series, extract_metric_name, parse_labels_from_series_key,
    resolve_sample_value,
};
use arc_swap::ArcSwap;
use asap_types::aggregation_config::AggregationConfig;
use sql_utilities::ast_matching::spatial_filter;
use sql_utilities::ast_matching::spatial_filter::SpatialPredicate;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;
use tracing::{debug, warn};

/// Distinct unrecognized spatial-filter clauses already warned about. This
/// check runs per (sample, config) in the ingest hot path, so warning
/// unconditionally would mean one log line per matching CSV row - up to
/// millions of times for one unrecognized clause. Warn once per distinct
/// clause per process instead.
fn warned_unsupported_clauses() -> &'static Mutex<HashSet<String>> {
    static CACHE: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashSet::new()))
}

/// Parsed spatial-filter clauses, keyed by the raw filter string. A config's
/// `spatial_filter` text never changes, but `sample_matches_spatial_filter`
/// used to split and parse it from scratch on every (sample, config) check -
/// with many configs sharing one metric (e.g. every plain `bgp_updates`
/// aggregation, differing only by this filter text), that is real repeated
/// work across millions of samples. Cache the parse instead: keyed by the
/// filter string itself (not by aggregation_id, which risks staleness if an
/// id is ever reused for a different filter), so distinct configs that
/// happen to share identical filter text also share one cache entry.
/// Unsupported filters are cached as fail-closed entries. They must never be
/// represented by a shortened predicate list, because that would turn a
/// filtered maintained state into a partially filtered or unfiltered one.
#[derive(Debug)]
struct CompiledSpatialFilter {
    predicates: Vec<SpatialPredicate>,
    fully_supported: bool,
}

fn parsed_spatial_filter_cache() -> &'static Mutex<HashMap<String, Arc<CompiledSpatialFilter>>> {
    static CACHE: OnceLock<Mutex<HashMap<String, Arc<CompiledSpatialFilter>>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn parsed_spatial_filter_clauses(filter: &str) -> Arc<CompiledSpatialFilter> {
    if let Some(cached) = parsed_spatial_filter_cache().lock().unwrap().get(filter) {
        return cached.clone();
    }

    // Use the shared compiler rather than the router's older top-level-only
    // splitter. The shared compiler recursively flattens parenthesized AND
    // groups, which is required for countIf surrogates such as q200:
    //   base_filter AND (nonempty AND toInt64OrNull(...) IS NULL)
    let (parsed, fully_supported) = match spatial_filter::compile_filter(filter) {
        Some(predicates) => (predicates, true),
        None => {
            let is_new = warned_unsupported_clauses()
                .lock()
                .unwrap()
                .insert(filter.to_string());
            if is_new {
                warn!(
                    "Rejecting samples for unsupported spatial filter during ingest routing \
                     (the maintained state fails closed rather than becoming unfiltered); \
                     further occurrences of this exact filter are suppressed: {}",
                    filter
                );
            }
            (Vec::new(), false)
        }
    };

    let parsed = Arc::new(CompiledSpatialFilter {
        predicates: parsed,
        fully_supported,
    });
    parsed_spatial_filter_cache()
        .lock()
        .unwrap()
        .insert(filter.to_string(), parsed.clone());
    parsed
}

/// Everything a source needs to push decoded samples into the worker pool.
#[derive(Clone)]
pub struct IngestContext {
    pub(crate) router: SeriesRouter,
    /// Aggregation configs for group-key extraction.
    /// Wrapped in Arc so the same ArcSwap is shared with PrecomputeEngineHandle.
    /// The handle calls ArcSwap::store() to push a new Vec; this context sees it
    /// immediately via the shared Arc pointer (lock-free on the read path).
    pub(crate) agg_configs: Arc<ArcSwap<Vec<Arc<AggregationConfig>>>>,
    /// When true, skip group-key extraction and pass raw samples through.
    pub(crate) pass_raw_samples: bool,
    /// Names of every registered `token_explode`/`token_pair_explode`
    /// computed label - the ones `row_expansion.rs` expands independently
    /// rather than cross-joining (see its doc comment). Used by
    /// `sample_matches_fanout_labels` to keep a fan-out dimension's
    /// per-item samples out of any aggregation that doesn't group by it.
    pub(crate) fanout_label_names: Arc<ArcSwap<HashSet<String>>>,
    /// Every computed label in the shared row schema. Missing values are
    /// rendered as empty so unrelated derivations cannot drop the entire
    /// row; a config that actually references such a label is rejected here.
    pub(crate) computed_label_names: Arc<ArcSwap<HashSet<String>>>,
    /// Cache for the metric-routing index, keyed on the pointer identity of
    /// the last-seen `agg_configs` snapshot - see `cached_metric_index`.
    pub(crate) index_cache:
        Arc<Mutex<Option<(Arc<Vec<Arc<AggregationConfig>>>, Arc<MetricIndex>)>>>,
}

/// An ingest source for the precompute engine.
///
/// Implementors decode incoming data (HTTP, Kafka, file, etc.) and push it
/// into the engine via [`route_decoded_samples`].
#[async_trait::async_trait]
pub trait IngestSource: Send + Sync {
    async fn run(
        self: Box<Self>,
        ctx: IngestContext,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

/// Indexes `configs` by every one of the four fields a sample's metric name
/// may be matched against (see `route_decoded_samples`), so routing a
/// sample is a hash lookup instead of a linear scan over every registered
/// config. A config whose fields collide on the same key string (common:
/// `metric` and `table_name` are often equal) is inserted once per distinct
/// key, not once per field, so it still appears at most once in any single
/// candidate list - matching the original scan's per-sample semantics
/// exactly.
///
/// Within each metric bucket, configs are further grouped by their exact
/// `spatial_filter` text. `sample_matches_spatial_filter`'s result depends
/// only on `(metric_name, labels, timestamp_ms, spatial_filter)` -
/// `spatial_filter_normalized` is a pure function of `spatial_filter`, so
/// it adds no further distinction - so every config sharing one filter
/// string gets the identical verdict for a given sample. At real workload
/// scale (156 independently-authored queries can easily produce a couple
/// hundred registered configs on one table, many sharing a filter as
/// generic as `collector = 'rrc00' AND operation = 'A'`), evaluating that
/// predicate once per DISTINCT filter and fanning the verdict out to every
/// config sharing it - instead of once per CONFIG - is the difference
/// between routing cost scaling with distinct filters vs. scaling with
/// total registered queries.
type MetricIndex = HashMap<String, Vec<(String, Vec<Arc<AggregationConfig>>)>>;

fn index_agg_configs_by_metric(configs: &[Arc<AggregationConfig>]) -> MetricIndex {
    let mut by_metric: HashMap<String, Vec<Arc<AggregationConfig>>> = HashMap::new();
    for cfg in configs {
        let mut keys: HashSet<&str> = HashSet::new();
        keys.insert(cfg.metric.as_str());
        keys.insert(cfg.spatial_filter_normalized.as_str());
        keys.insert(cfg.spatial_filter.as_str());
        if let Some(table_name) = cfg.table_name.as_deref() {
            keys.insert(table_name);
        }
        for key in keys {
            by_metric
                .entry(key.to_string())
                .or_default()
                .push(cfg.clone());
        }
    }

    by_metric
        .into_iter()
        .map(|(metric_key, cfgs)| {
            let mut by_filter: HashMap<String, Vec<Arc<AggregationConfig>>> = HashMap::new();
            for cfg in cfgs {
                by_filter
                    .entry(cfg.spatial_filter.clone())
                    .or_default()
                    .push(cfg);
            }
            (metric_key, by_filter.into_iter().collect())
        })
        .collect()
}

/// Rebuilding `index_agg_configs_by_metric` is real, non-trivial work (a
/// nested HashMap keyed by cloned Strings, over every registered config) -
/// fine to pay once per ingest run, but `route_decoded_samples` runs once
/// per ~5000-sample batch, so without caching this was rebuilt from
/// scratch thousands of times per file, dwarfing the very routing cost it
/// was meant to cut. `agg_configs` only actually changes on a rare runtime
/// config swap (`PrecomputeEngineHandle::update_streaming_config`), so
/// caching it keyed on the *pointer identity* of the loaded `Arc` - not
/// rebuilding unless that pointer differs from last time - is correct by
/// construction: a stale index is only ever served for a config set that
/// is, by pointer equality, the exact same set already indexed.
fn cached_metric_index(
    ctx: &IngestContext,
    agg_configs: &Arc<Vec<Arc<AggregationConfig>>>,
) -> Arc<MetricIndex> {
    let mut cache = ctx.index_cache.lock().unwrap();
    if let Some((cached_configs, cached_index)) = cache.as_ref() {
        if Arc::ptr_eq(cached_configs, agg_configs) {
            return cached_index.clone();
        }
    }
    let fresh = Arc::new(index_agg_configs_by_metric(agg_configs));
    *cache = Some((agg_configs.clone(), fresh.clone()));
    fresh
}

/// A row fans out into several samples per registered fan-out computed
/// label (`token_explode`/`token_pair_explode` - see row_expansion.rs), one
/// "representative" variant (every fan-out label held at "") plus one
/// variant per (dimension, real value). This keeps each dimension's
/// per-item samples out of every OTHER aggregation on the same table:
///
/// - a config that groups (or aggregates/rolls up) by a given fan-out label
///   only matches variants carrying a REAL value for it;
/// - a config that references NO fan-out label only matches the
///   representative variant (every fan-out label empty) - so a plain or
///   physically-grouped count still sees exactly one sample per real row,
///   not one per fan-out item.
///
/// Without this, two unrelated queries' fan-out labels sharing one ingest
/// batch (e.g. an AS-path edge-extraction query and a full-path-listing
/// query) would inflate every other aggregation on that table by roughly
/// the product of their fan-out sizes - every duplicate sample from BOTH
/// dimensions' cartesian product would match a plain count's empty
/// `grouping_labels` indiscriminately.
fn sample_matches_fanout_labels(
    labels: &HashMap<&str, &str>,
    config: &AggregationConfig,
    fanout_label_names: &HashSet<String>,
    computed_label_names: &HashSet<String>,
) -> bool {
    // These lists are tiny (normally 0-2 entries). Building a HashSet here
    // used to allocate on every (sample, matching config) pair, which is a
    // major cost at MRT scale. A short linear scan is both cheaper and
    // allocation-free.
    let references = |name: &str| {
        config
            .grouping_labels
            .labels
            .iter()
            .chain(config.aggregated_labels.labels.iter())
            .chain(config.rollup_labels.labels.iter())
            .any(|label| label == name)
    };
    for fanout_name in fanout_label_names {
        let has_real_value = labels
            .get(fanout_name.as_str())
            .is_some_and(|v| !v.is_empty());
        let config_wants_it = references(fanout_name);
        if has_real_value != config_wants_it {
            return false;
        }
    }
    for computed_name in computed_label_names {
        if fanout_label_names.contains(computed_name) {
            continue;
        }
        if references(computed_name)
            && !labels
                .get(computed_name.as_str())
                .is_some_and(|value| !value.is_empty())
        {
            return false;
        }
    }
    true
}

pub(crate) fn extract_group_key(
    labels: &HashMap<&str, &str>,
    config: &AggregationConfig,
) -> String {
    let mut values = Vec::new();
    for label_name in &config.grouping_labels.labels {
        if let Some(val) = labels.get(label_name.as_str()) {
            values.push(*val);
        } else {
            values.push("");
        }
    }
    values.join(";")
}

/// Evaluate the label/timestamp-filter subset emitted by the SQL planner for
/// precompute routing, e.g.:
///
/// collector = 'rrc00' AND operation = 'A' AND startsWith(prefix, '10.')
///
/// Per-clause parsing and evaluation is `sql_utilities::spatial_filter`'s -
/// the single implementation shared with the planner's pre-flight
/// `is_ingest_filter_fully_enforceable` check, so a clause shape one side
/// recognizes and the other doesn't can't happen. If a clause still isn't
/// understood (some shape neither side has been taught yet), fail closed:
/// an unsupported filtered state must never silently become an unfiltered
/// maintained state.
fn sample_matches_spatial_filter(
    metric_name: &str,
    labels: &HashMap<&str, &str>,
    timestamp_ms: i64,
    config: &AggregationConfig,
) -> bool {
    let filter = config.spatial_filter.trim();

    if filter.is_empty() {
        return true;
    }

    // Preserve compatibility with older configs that used spatial_filter as a
    // metric-like matcher rather than a label predicate.
    if filter == metric_name || config.spatial_filter_normalized == metric_name {
        return true;
    }

    let compiled = parsed_spatial_filter_clauses(filter);
    if !compiled.fully_supported {
        return false;
    }
    for parsed in &compiled.predicates {
        if !spatial_filter::evaluate_predicate(parsed, labels, timestamp_ms) {
            return false;
        }
    }

    true
}

/// Group decoded samples by (agg_id, group_key) and route them to workers.
///
/// Returns an error if the router fails to deliver any message.
pub(crate) async fn route_decoded_samples(
    ctx: &IngestContext,
    samples: Vec<DecodedSample>,
    ingest_received_at: Instant,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    route_decoded_samples_filtered(ctx, samples, ingest_received_at, None).await
}

pub(crate) async fn route_decoded_samples_to_aggregation_ids(
    ctx: &IngestContext,
    samples: Vec<DecodedSample>,
    ingest_received_at: Instant,
    target_aggregation_ids: &HashSet<u64>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    route_decoded_samples_filtered(
        ctx,
        samples,
        ingest_received_at,
        Some(target_aggregation_ids),
    )
    .await
}

async fn route_decoded_samples_filtered(
    ctx: &IngestContext,
    samples: Vec<DecodedSample>,
    ingest_received_at: Instant,
    target_aggregation_ids: Option<&HashSet<u64>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if samples.is_empty() {
        return Ok(());
    }

    if ctx.pass_raw_samples {
        let mut by_series: HashMap<&str, Vec<(i64, f64)>> = HashMap::new();
        for s in &samples {
            by_series
                .entry(&s.labels)
                .or_default()
                .push((s.timestamp_ms, s.value));
        }
        let messages: Vec<WorkerMessage> = by_series
            .into_iter()
            .map(|(k, v)| WorkerMessage::RawSamples {
                series_key: k.to_string(),
                samples: v,
                ingest_received_at,
            })
            .collect();
        ctx.router
            .route_group_batch(messages, ingest_received_at)
            .await?;
        return Ok(());
    }

    // Group-by mode: for each sample, find matching agg configs and group by
    // (agg_id, group_key). This is the equivalent of Arroyo's GROUP BY.
    //
    // Key: (agg_id, group_key) → Vec<(series_key, timestamp_ms, value, arg_value)>
    type GroupKey = (u64, String);
    type SampleTuple = (
        crate::data_model::KeyByLabelValues,
        i64,
        f64,
        Option<String>,
    );
    let mut by_group: HashMap<GroupKey, Vec<SampleTuple>> = HashMap::new();

    // Load agg_configs once per request (lock-free ArcSwap read). Using
    // load_full (an owned Arc, not a Guard) so its pointer can be compared
    // and cached across calls in cached_metric_index below.
    let agg_configs = ctx.agg_configs.load_full();

    // On first batch: log config metrics vs sample metric to diagnose mismatches.
    static FIRST_BATCH_LOGGED: AtomicBool = AtomicBool::new(false);
    if !FIRST_BATCH_LOGGED.swap(true, Ordering::Relaxed) {
        if let Some(first) = samples.first() {
            let sample_metric = extract_metric_name(&first.labels);
            warn!(
                sample_metric,
                sample_labels = %first.labels,
                num_agg_configs = agg_configs.len(),
                "routing: first batch diagnostic"
            );
            for cfg in agg_configs.iter() {
                warn!(
                    agg_id = cfg.aggregation_id,
                    config_metric = %cfg.metric,
                    config_spatial_filter = %cfg.spatial_filter,
                    table_name = ?cfg.table_name,
                    "routing: agg config metric"
                );
            }
        }
    }

    // A sample matches a config if its metric name equals any one of the
    // config's four possible metric-identifying fields (see the loop below,
    // pre-index rewrite). Scanning all registered configs per sample was
    // O(samples * configs): fine at a handful of configs, but a real
    // workload can register 1,000+ (one or more per recognized query), and
    // this loop runs per sample - the actual ingest throughput bottleneck
    // at that scale, independent of file-parsing parallelism. Indexing by
    // metric name once per batch turns the per-sample cost into a hash
    // lookup against the small candidate set that could actually match,
    // matching the O(1)-per-field-per-config semantics of the original
    // scan exactly (each config appears at most once per candidate list,
    // even if more than one of its four fields collides on the same key).
    let metric_index = cached_metric_index(ctx, &agg_configs);
    let fanout_label_names = ctx.fanout_label_names.load_full();
    let computed_label_names = ctx.computed_label_names.load_full();

    let mut matched_samples: usize = 0;
    for s in &samples {
        let metric_name = extract_metric_name(&s.labels);
        let Some(filter_groups) = metric_index.get(metric_name) else {
            continue;
        };
        // Parsed once per sample and shared across every candidate config,
        // rather than once per (sample, candidate) - candidates sharing a
        // metric (e.g. every plain `bgp_updates` aggregation, differing
        // only by spatial_filter) previously each re-parsed the identical
        // label string from scratch.
        let labels = parse_labels_from_series_key(&s.labels);
        for (_filter_text, group_configs) in filter_groups {
            // Every config in this group shares the identical spatial_filter
            // text, so the (expensive: clause-by-clause predicate
            // evaluation) filter check is evaluated once per group instead
            // of once per config - any member is a valid representative,
            // since sample_matches_spatial_filter only reads
            // spatial_filter/spatial_filter_normalized off it, both
            // identical across the group.
            let representative = &group_configs[0];
            if !sample_matches_spatial_filter(metric_name, &labels, s.timestamp_ms, representative)
            {
                continue;
            }
            for config in group_configs {
                if target_aggregation_ids.is_some_and(|ids| !ids.contains(&config.aggregation_id)) {
                    continue;
                }
                if !sample_matches_fanout_labels(
                    &labels,
                    config,
                    fanout_label_names.as_ref(),
                    computed_label_names.as_ref(),
                ) {
                    continue;
                }

                matched_samples += 1;
                let group_key = extract_group_key(&labels, config);
                let aggregated_key = extract_aggregated_key_from_series(&labels, config);
                let resolved_value = if config.aggregation_type
                    == promql_utilities::query_logics::enums::AggregationType::MultipleSum
                    && config.aggregation_sub_type.eq_ignore_ascii_case("count")
                {
                    1.0
                } else {
                    resolve_sample_value(&labels, s.value, config)
                };
                by_group
                    .entry((config.aggregation_id, group_key))
                    .or_default()
                    .push((
                        aggregated_key,
                        s.timestamp_ms,
                        resolved_value,
                        s.arg_value.clone(),
                    ));
            }
        }
    }

    debug!(
        total_samples = samples.len(),
        matched_samples,
        groups_formed = by_group.len(),
        "routing: batch match summary"
    );

    let messages: Vec<WorkerMessage> = by_group
        .into_iter()
        .map(
            |((agg_id, group_key), samples)| WorkerMessage::GroupSamples {
                agg_id,
                group_key,
                samples,
                ingest_received_at,
            },
        )
        .collect();

    ctx.router
        .route_group_batch(messages, ingest_received_at)
        .await?;
    Ok(())
}

#[cfg(test)]
mod fanout_label_tests {
    use super::*;
    use promql_utilities::data_model::KeyByLabelNames;
    use promql_utilities::query_logics::enums::AggregationType;

    fn config_grouped_by(labels: &[&str]) -> AggregationConfig {
        AggregationConfig::new(
            1,
            AggregationType::Sum,
            "".to_string(),
            HashMap::new(),
            KeyByLabelNames::new(labels.iter().map(|s| s.to_string()).collect()),
            KeyByLabelNames::empty(),
            KeyByLabelNames::empty(),
            "".to_string(),
            60_000,
            60_000,
            asap_types::enums::WindowType::Tumbling,
            0,
            "".to_string(),
            "bgp".to_string(),
            None,
            None,
            None,
            None,
        )
    }

    fn fanout_names() -> HashSet<String> {
        ["as_edge", "asn"].iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn plain_config_only_matches_representative_variant() {
        let plain = config_grouped_by(&[]);
        let representative: HashMap<&str, &str> = [("as_edge", ""), ("asn", "")].into();
        let edge_variant: HashMap<&str, &str> = [("as_edge", "('1','2')"), ("asn", "")].into();
        assert!(sample_matches_fanout_labels(
            &representative,
            &plain,
            &fanout_names(),
            &fanout_names()
        ));
        assert!(!sample_matches_fanout_labels(
            &edge_variant,
            &plain,
            &fanout_names(),
            &fanout_names()
        ));
    }

    #[test]
    fn fanout_grouped_config_only_matches_its_own_variant() {
        let by_as_edge = config_grouped_by(&["as_edge"]);
        let representative: HashMap<&str, &str> = [("as_edge", ""), ("asn", "")].into();
        let edge_variant: HashMap<&str, &str> = [("as_edge", "('1','2')"), ("asn", "")].into();
        let asn_variant: HashMap<&str, &str> = [("as_edge", ""), ("asn", "1")].into();
        assert!(!sample_matches_fanout_labels(
            &representative,
            &by_as_edge,
            &fanout_names(),
            &fanout_names()
        ));
        assert!(sample_matches_fanout_labels(
            &edge_variant,
            &by_as_edge,
            &fanout_names(),
            &fanout_names()
        ));
        assert!(!sample_matches_fanout_labels(
            &asn_variant,
            &by_as_edge,
            &fanout_names(),
            &fanout_names()
        ));
    }

    #[tokio::test]
    async fn targeted_replay_routes_only_requested_aggregation_ids() {
        let mut cfg1 = config_grouped_by(&[]);
        cfg1.aggregation_id = 1;
        let mut cfg2 = config_grouped_by(&[]);
        cfg2.aggregation_id = 2;

        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let ctx = IngestContext {
            router: SeriesRouter::new(vec![tx]),
            agg_configs: std::sync::Arc::new(arc_swap::ArcSwap::from_pointee(vec![
                std::sync::Arc::new(cfg1),
                std::sync::Arc::new(cfg2),
            ])),
            pass_raw_samples: false,
            fanout_label_names: std::sync::Arc::new(
                arc_swap::ArcSwap::from_pointee(HashSet::new()),
            ),
            computed_label_names: std::sync::Arc::new(arc_swap::ArcSwap::from_pointee(
                HashSet::new(),
            )),
            index_cache: std::sync::Arc::new(std::sync::Mutex::new(None)),
        };
        let samples = vec![DecodedSample {
            labels: "bgp{}".to_string(),
            timestamp_ms: 1_704_067_200_000,
            value: 1.0,
            arg_value: None,
        }];
        let target_ids: HashSet<u64> = [2].into_iter().collect();

        route_decoded_samples_to_aggregation_ids(&ctx, samples, Instant::now(), &target_ids)
            .await
            .unwrap();

        let msg = rx.try_recv().expect("expected one routed group");
        match msg {
            WorkerMessage::GroupSamples {
                agg_id, samples, ..
            } => {
                assert_eq!(agg_id, 2);
                assert_eq!(samples.len(), 1);
            }
            other => panic!("unexpected message: {other:?}"),
        }
        assert!(
            rx.try_recv().is_err(),
            "only the targeted aggregation should receive samples"
        );
    }

    #[test]
    fn no_registered_fanout_labels_matches_everything() {
        let plain = config_grouped_by(&[]);
        let labels: HashMap<&str, &str> = [("peer_ip", "1.2.3.4")].into();
        assert!(sample_matches_fanout_labels(
            &labels,
            &plain,
            &HashSet::new(),
            &HashSet::new()
        ));
    }

    #[test]
    fn q200_parenthesized_numeric_validation_filter_is_enforced() {
        let mut config = config_grouped_by(&[]);
        config.spatial_filter = "collector = 'rrc00' AND \
            (toString(local_pref) != '' AND \
             toInt64OrNull(toString(local_pref)) IS NULL)"
            .to_string();
        config.spatial_filter_normalized = config.spatial_filter.clone();

        let malformed: HashMap<&str, &str> =
            [("collector", "rrc00"), ("local_pref", "not-a-number")].into();
        let numeric: HashMap<&str, &str> = [("collector", "rrc00"), ("local_pref", "100")].into();
        let empty: HashMap<&str, &str> = [("collector", "rrc00"), ("local_pref", "")].into();

        assert!(sample_matches_spatial_filter("bgp", &malformed, 0, &config));
        assert!(!sample_matches_spatial_filter("bgp", &numeric, 0, &config));
        assert!(!sample_matches_spatial_filter("bgp", &empty, 0, &config));
    }

    #[test]
    fn unsupported_ingest_filter_fails_closed() {
        let mut config = config_grouped_by(&[]);
        config.spatial_filter = "collector = 'rrc00' AND unsupportedFn(prefix) = 1".into();
        config.spatial_filter_normalized = config.spatial_filter.clone();
        let labels: HashMap<&str, &str> = [("collector", "rrc00"), ("prefix", "10.0.0.0/8")].into();

        assert!(!sample_matches_spatial_filter("bgp", &labels, 0, &config));
    }

    #[test]
    fn missing_computed_label_only_excludes_states_that_reference_it() {
        let plain = config_grouped_by(&["prefix_len"]);
        let ipv4_only = config_grouped_by(&["supernet"]);
        let labels: HashMap<&str, &str> = [("prefix_len", "48"), ("supernet", "")].into();
        let computed: HashSet<String> = ["prefix_len", "supernet"]
            .into_iter()
            .map(str::to_string)
            .collect();

        assert!(sample_matches_fanout_labels(
            &labels,
            &plain,
            &HashSet::new(),
            &computed,
        ));
        assert!(!sample_matches_fanout_labels(
            &labels,
            &ipv4_only,
            &HashSet::new(),
            &computed,
        ));
    }
}
