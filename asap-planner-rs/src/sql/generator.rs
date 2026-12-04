use asap_types::computed_label::ComputedLabelConfig;
use asap_types::derived_value::DerivedValueConfig;
use asap_types::enums::CleanupPolicy;
use asap_types::stateful_transition::StatefulTransitionConfig;
use asap_types::workload_plan::{
    MaintainedRepresentation as MetadataMaintainedRepresentation, WorkloadPlanMetadata,
};
use indexmap::IndexMap;
use promql_utilities::query_logics::enums::AggregationType;
use serde_yaml::Value as YamlValue;
use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::config::input::{SQLControllerConfig, SQLQueryExecution, TableDefinition};
use crate::error::ControllerError;
use crate::generator::{
    build_aggregation_entry, GeneratorOutput, PuntedQuery, KEY_AGGREGATIONS, KEY_CLEANUP_POLICY,
    KEY_METADATA_COLUMNS, KEY_NAME, KEY_QUERIES, KEY_TABLES, KEY_TIME_COLUMN, KEY_VALUE_COLUMNS,
};

type TemporalBindingMetadata = HashMap<String, (String, u64)>;

/// Physical-role discriminator for a top-k sketch that supplies only the
/// candidate keys of a composite query.  A direct top-k query exposes the
/// sketch's scores as its result, whereas a composite query re-probes exact
/// sibling states for the selected keys.  Treating those roles as the same
/// deduplication identity can also mix their different temporal contracts.
const COMPOSITE_CANDIDATE_PARAM: &str = "composite_candidate_only";
/// q507's held-out correctness gate passes with this candidate width because
/// the heap selects keys only; exact sibling states supply the rendered
/// announcement, withdrawal, and total scores. Direct top-k result heaps keep
/// the workload's wider accuracy floor.
const COMPOSITE_CANDIDATE_CMS_WIDTH: u64 = 16_384;

/// A composite query that is refreshed inside its own logical range needs
/// exact sub-window reconstruction. The classic aggregate executor has a
/// hierarchical temporal-cover path for that contract; the current nested
/// histogram/running-total executors do not yet expose the same guarantee.
fn recurring_composite_needs_exact_backend(cadence: &TemporalCadenceDiagnostic) -> bool {
    cadence
        .shortest_required_duration_ms
        .is_some_and(|range_ms| cadence.effective_repetition_ms < range_ms)
}

/// Membership over a terminal AS-path regex depends on a computed origin-AS
/// dimension in the inner set. The correlated membership executor cannot yet
/// reconstruct that residual after independently sharing the inner state.
fn correlated_membership_needs_exact_backend(inner_query: &str) -> bool {
    let normalized = inner_query
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect::<String>()
        .to_ascii_lowercase();
    normalized.contains("match(as_path,'(^|)") && normalized.contains("$')")
}

fn materialize_temporal_hierarchy(
    dedup_map: &mut IndexMap<String, IntermediateAggConfig>,
    query_keys_map: &mut IndexMap<String, Vec<(String, Option<u64>)>>,
    original_query_map: &HashMap<String, std::collections::BTreeMap<String, Vec<String>>>,
    temporal_cadence: &[TemporalCadenceDiagnostic],
    cleanup_policy: CleanupPolicy,
) -> TemporalBindingMetadata {
    let plans: HashMap<&str, &HierarchicalWindowPlan> = temporal_cadence
        .iter()
        .filter_map(|entry| {
            entry
                .hierarchical_window
                .as_ref()
                .map(|plan| (entry.query_id.as_str(), plan))
        })
        .collect();
    let original_states = dedup_map.clone();
    let mut metadata = HashMap::new();

    for (registered_query, bindings) in query_keys_map.iter_mut() {
        let query_plans = original_query_map
            .get(registered_query)
            .into_iter()
            .flat_map(|queries| queries.keys())
            .filter_map(|query_id| plans.get(query_id.as_str()))
            .collect::<Vec<_>>();
        let mut levels = query_plans
            .iter()
            .flat_map(|plan| plan.levels_ms.iter().copied())
            .collect::<Vec<_>>();
        levels.sort_unstable();
        levels.dedup();
        if levels.is_empty() {
            continue;
        }
        let required_range_ms = query_plans
            .iter()
            .map(|plan| plan.range_ms)
            .max()
            .unwrap_or_default();

        let previous = std::mem::take(bindings);
        for (state_key, cleanup) in previous {
            let Some(base) = original_states.get(&state_key) else {
                continue;
            };
            // All levels derived from one semantic state share a group.  The
            // identifying key itself is stable and also prevents two distinct
            // aggregate roles from being mixed at serving time.
            let temporal_group = format!("sql-temporal:{state_key}");
            for level_ms in levels.iter().copied() {
                let mut level = base.clone();
                level.window_type = asap_types::enums::WindowType::Tumbling;
                level.window_size_ms = level_ms;
                level.slide_interval_ms = level_ms;
                level.offset_ms = 0;
                let level_key = level.identifying_key();
                dedup_map.entry(level_key.clone()).or_insert(level);
                metadata.insert(level_key.clone(), (temporal_group.clone(), level_ms));
                // Circular retention is a number of physical panes, so it
                // must be scaled for each level in the hierarchy. Reusing a
                // one-minute query's cleanup count for an hourly level keeps
                // days of unnecessary state. One spare pane protects the
                // boundary being sealed while a query reads the previous
                // complete range.
                let level_cleanup = match cleanup_policy {
                    CleanupPolicy::CircularBuffer if required_range_ms > 0 => {
                        Some(required_range_ms.div_ceil(level_ms).saturating_add(1))
                    }
                    _ => cleanup,
                };
                bindings.push((level_key, level_cleanup));
            }
        }
    }
    let referenced = query_keys_map
        .values()
        .flat_map(|bindings| bindings.iter().map(|(key, _)| key))
        .cloned()
        .collect::<std::collections::HashSet<_>>();
    dedup_map.retain(|key, _| referenced.contains(key));
    metadata
}

fn prune_unowned_registrations(
    query_keys_map: &mut IndexMap<String, Vec<(String, Option<u64>)>>,
    dedup_map: &mut IndexMap<String, IntermediateAggConfig>,
    original_query_map: &HashMap<String, std::collections::BTreeMap<String, Vec<String>>>,
) -> usize {
    let registration_count_before = query_keys_map.len();
    query_keys_map.retain(|registered, _| original_query_map.contains_key(registered));
    let referenced_states: HashSet<String> = query_keys_map
        .values()
        .flat_map(|registered| registered.iter().map(|(state, _)| state.clone()))
        .collect();
    dedup_map.retain(|state, _| referenced_states.contains(state));
    registration_count_before - query_keys_map.len()
}

/// Remove queries that query-shape recognition has explicitly assigned to the
/// exact backend from the set whose maintained-state bundles are validated.
///
/// `punted_queries` predates stable query IDs and therefore records SQL text.
/// Matching the original text here is deliberate: it does not turn a failed
/// local validation into a fallback.  It only reconciles queries for which an
/// earlier recognition branch already emitted an explicit backend route.
fn remove_explicit_backend_queries(
    original_queries: &mut Vec<OriginalSqlQuery>,
    temporal_cadence: &mut Vec<TemporalCadenceDiagnostic>,
    punted_queries: &[PuntedQuery],
) -> HashSet<String> {
    let backend_sql: HashSet<&str> = punted_queries
        .iter()
        .map(|punted| punted.query.as_str())
        .collect();
    let routed: HashSet<String> = original_queries
        .iter()
        .filter(|query| backend_sql.contains(query.sql.as_str()))
        .map(|query| query.query_id.clone())
        .collect();
    original_queries.retain(|query| !routed.contains(&query.query_id));
    temporal_cadence.retain(|cadence| !routed.contains(&cadence.query_id));
    routed
}
use crate::planner::agg_config::IntermediateAggConfig;
use crate::planner::sql::SQLSingleQueryProcessor;
use crate::sql::logical_plan::{
    build_original_query_registration_map, build_sql_workload_logical_plan,
    validate_original_query_registration_map, validate_selected_workload_plan, OriginalSqlQuery,
};
use crate::sql::temporal::{
    plan_workload_hierarchy, select_effective_repetition, HierarchicalWindowPlan,
    TemporalCadenceDiagnostic, TemporalQueryContract,
};
use crate::StreamingEngine;
use sql_utilities::ast_matching::pattern_rewrites::{
    build_derived_ratio_surrogates, build_grand_total_pct_surrogate,
    build_group_by_having_count_surrogate, build_hidden_countif_having_surrogates,
    build_multi_aggregate_surrogates, build_running_total_surrogate,
    build_two_stage_histogram_inner_surrogate, build_weekly_moas_histogram_inner_surrogate,
    is_ingest_filter_fully_enforceable, looks_like_lag_gap_sql, looks_like_lag_transition_sql,
    parse_bucketed_topn_query, parse_correlated_in_subquery_query, parse_derived_ratio_query,
    parse_grand_total_pct_query, parse_group_by_having_count_query,
    parse_hidden_countif_having_query, parse_lag_transition_query, parse_multi_aggregate_query,
    parse_order_by_and_limit, parse_running_total_query, parse_two_stage_histogram_query,
    parse_weekly_moas_histogram_query, supports_ordered_transition_summary,
};

pub struct SQLRuntimeOptions {
    pub streaming_engine: StreamingEngine,
    pub query_evaluation_time: Option<f64>,
    pub data_ingestion_interval_ms: u64,
    pub greedy_physical: Option<crate::sql::greedy_physical::SqlGreedyOptions>,
    /// Workload-level representation selection. This is intentionally separate
    /// from `greedy_physical`, which only sizes an already-selected sketch.
    pub workload_planner: Option<crate::sql::workload_optimizer::WorkloadPlannerOptions>,
}

fn original_query_id(group_id: u32, query_index: usize, query_count: usize) -> String {
    if query_count == 1 {
        format!("q{group_id:03}")
    } else {
        format!("q{group_id:03}_{}", query_index + 1)
    }
}

/// Resolve `execution: auto` without consulting query IDs or SQL text. Charge
/// each exact query for the complete physical states it needs. If several
/// exact queries share an oversized state, they will all cross the same budget
/// and be routed together; approximate co-owners may keep a bounded version.
fn route_oversized_auto_exact_states(
    config: &SQLControllerConfig,
    options: Option<&crate::sql::workload_optimizer::WorkloadPlannerOptions>,
    original_queries: &mut Vec<OriginalSqlQuery>,
    query_keys_map: &mut IndexMap<String, Vec<(String, Option<u64>)>>,
    dedup_map: &mut IndexMap<String, IntermediateAggConfig>,
    temporal_cadence: &mut Vec<TemporalCadenceDiagnostic>,
    punted_queries: &mut Vec<PuntedQuery>,
) -> HashSet<String> {
    let Some(options) = options else {
        return HashSet::new();
    };
    let Some(budget) = options.max_local_exact_set_state_bytes else {
        return HashSet::new();
    };

    let auto_ids: HashSet<String> = config
        .query_groups
        .iter()
        .enumerate()
        // Approximate queries may initially lower to exact states before the
        // workload optimizer replaces them with bounded sketches. Do not punt
        // those early; this pre-pass is only for genuinely exact contracts.
        .filter(|(_, group)| {
            group.execution == SQLQueryExecution::Auto
                && group.controller_options.accuracy_sla >= 1.0
        })
        .flat_map(|(group_index, group)| {
            let group_id = group.id.unwrap_or((group_index + 1) as u32);
            (0..group.queries.len()).map(move |query_index| {
                original_query_id(group_id, query_index, group.queries.len())
            })
        })
        .collect();
    if auto_ids.is_empty() {
        return HashSet::new();
    }

    let registrations =
        build_original_query_registration_map(original_queries, query_keys_map, dedup_map);
    let mut states_by_query: HashMap<String, HashMap<String, Option<u64>>> = HashMap::new();
    for (registered, owners) in &registrations {
        let Some(bindings) = query_keys_map.get(registered) else {
            continue;
        };
        for (state_key, cleanup) in bindings {
            for query_id in owners.keys() {
                states_by_query
                    .entry(query_id.clone())
                    .or_default()
                    .entry(state_key.clone())
                    .or_insert(*cleanup);
            }
        }
    }

    let mut routed = HashSet::new();
    for query in original_queries.iter() {
        if !auto_ids.contains(&query.query_id) {
            continue;
        }
        let projected_bytes = states_by_query
            .get(&query.query_id)
            .into_iter()
            .flat_map(|states| states.iter())
            .filter_map(|(state_key, cleanup)| {
                dedup_map.get(state_key).and_then(|cfg| {
                    crate::sql::workload_optimizer::estimated_retained_local_exact_bytes(
                        cfg, *cleanup, options,
                    )
                })
            })
            .sum::<f64>();
        if projected_bytes > budget {
            tracing::info!(
                query_id = %query.query_id,
                projected_exact_state_bytes = projected_bytes,
                local_exact_state_budget_bytes = budget,
                "routing oversized auto exact-state query to SQL backend"
            );
            routed.insert(query.query_id.clone());
            punted_queries.push(PuntedQuery {
                query: query.sql.clone(),
            });
        }
    }
    if routed.is_empty() {
        return routed;
    }

    original_queries.retain(|query| !routed.contains(&query.query_id));
    temporal_cadence.retain(|cadence| !routed.contains(&cadence.query_id));
    query_keys_map.retain(|registered, _| {
        registrations.get(registered).is_none_or(|owners| {
            owners.is_empty() || owners.keys().any(|query_id| !routed.contains(query_id))
        })
    });
    let referenced: HashSet<String> = query_keys_map
        .values()
        .flat_map(|bindings| bindings.iter().map(|(state_key, _)| state_key.clone()))
        .collect();
    dedup_map.retain(|state_key, _| referenced.contains(state_key));
    routed
}

pub fn generate_sql_plan(
    config: &SQLControllerConfig,
    opts: &SQLRuntimeOptions,
) -> Result<GeneratorOutput, ControllerError> {
    let eval_time: f64 = opts.query_evaluation_time.unwrap_or_else(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs_f64()
    });

    let cleanup_policy = config
        .aggregate_cleanup
        .as_ref()
        .and_then(|c| c.policy)
        .unwrap_or(CleanupPolicy::ReadBased);

    // Validate T % data_ingestion_interval_ms == 0
    for qg in &config.query_groups {
        if qg.repetition_delay_ms % opts.data_ingestion_interval_ms != 0 {
            return Err(ControllerError::PlannerError(format!(
                "repetition_delay_ms {} is not a multiple of data_ingestion_interval_ms {}",
                qg.repetition_delay_ms, opts.data_ingestion_interval_ms
            )));
        }
    }

    // Validate that all tables have metadata_columns populated (either from config
    // or filled in by from_file_with_discovery before reaching here).
    for t in &config.tables {
        if t.metadata_columns.is_empty() {
            return Err(ControllerError::PlannerError(format!(
                "Table '{}' has no metadata_columns. List them in the config file \
                 or pass --clickhouse-url for auto-discovery.",
                t.name
            )));
        }
    }

    // Check for duplicate queries
    let mut seen_queries = std::collections::HashSet::new();
    for qg in &config.query_groups {
        for q in &qg.queries {
            if !seen_queries.insert(q.clone()) {
                return Err(ControllerError::DuplicateQuery(q.clone()));
            }
        }
    }

    // Dedup map: identifying_key -> IntermediateAggConfig
    let mut dedup_map: IndexMap<String, IntermediateAggConfig> = IndexMap::new();
    // query_string -> Vec<(key, cleanup_param)>
    let mut query_keys_map: IndexMap<String, Vec<(String, Option<u64>)>> = IndexMap::new();
    // Stateful transitions the planner auto-detected (e.g. lagInFrame queries),
    // deduped by derived metric_name - multiple queries referencing the same
    // derived stream only need one operator maintaining it.
    let mut stateful_transitions: IndexMap<String, StatefulTransitionConfig> = IndexMap::new();
    // Computed labels the planner auto-detected (e.g. origin-ASN extraction),
    // deduped by label name.
    let mut computed_label_cols: IndexMap<String, ComputedLabelConfig> = IndexMap::new();
    // Virtual tables for derived metric streams (currently just lag-gap's
    // "gap" value column) that don't correspond to any user-configured
    // table - deduped by table name so multiple lag-gap queries sharing a
    // derived metric only register it once.
    let mut extra_tables: IndexMap<String, TableDefinition> = IndexMap::new();
    // Derived-value ingest streams (e.g. `min(timestamp)`, `avg(med)`) the
    // planner auto-detected, deduped by derived metric_name.
    let mut derived_value_cols: IndexMap<String, DerivedValueConfig> = IndexMap::new();
    // Queries with no GROUP BY and no aggregate function - raw/DISTINCT row
    // scans no precomputed summary can ever answer. Left out of both
    // dedup_map and query_keys_map entirely, so they never appear in
    // inference_config.yaml; at query time the local engine simply won't
    // recognize them and (if forward_unsupported_queries is enabled) they
    // fall through to the ClickHouse fallback for an exact answer.
    let mut punted_queries: Vec<PuntedQuery> = Vec::new();
    // `execution: auto` queries that are structurally understood but whose
    // exact temporal/correlated semantics are not yet implemented locally.
    // They are deliberately routed to the SQL backend and must not later be
    // required to have a maintained-state registration.
    let mut capability_routed_query_ids: HashSet<String> = HashSet::new();

    let mut temporal_cadence: Vec<TemporalCadenceDiagnostic> = Vec::new();
    for (group_index, qg) in config.query_groups.iter().enumerate() {
        let group_id = qg.id.unwrap_or((group_index + 1) as u32);
        if qg.execution == SQLQueryExecution::Backend {
            for query_string in &qg.queries {
                tracing::info!(
                    query_group_id = group_id,
                    query = %query_string,
                    "routing query to the exact SQL backend by planner policy"
                );
                punted_queries.push(PuntedQuery {
                    query: query_string.clone(),
                });
            }
            continue;
        }
        for (query_index, query_string) in qg.queries.iter().enumerate() {
            let query_id = original_query_id(group_id, query_index, qg.queries.len());
            let cadence =
                select_effective_repetition(query_id.clone(), query_string, qg.repetition_delay_ms);
            let effective_repetition_ms = cadence.effective_repetition_ms;
            if effective_repetition_ms % opts.data_ingestion_interval_ms != 0 {
                return Err(ControllerError::PlannerError(format!(
                    "effective repetition_delay_ms {} is not a multiple of data_ingestion_interval_ms {} for {}",
                    effective_repetition_ms, opts.data_ingestion_interval_ms, cadence.query_id
                )));
            }
            temporal_cadence.push(cadence.clone());
            // A partitioned top-N whose dashboard cadence falls inside its
            // physical time bucket needs an exact partial-bucket view. The
            // current local executor registers one bucket-sized state and
            // cannot reconstruct those partial prefixes without finer panes.
            if let Some(bucketed) = parse_bucketed_topn_query(query_string) {
                if effective_repetition_ms < bucketed.bucket_ms {
                    tracing::warn!(
                        query = %query_string,
                        cadence_ms = effective_repetition_ms,
                        bucket_ms = bucketed.bucket_ms,
                        "routing recurring bucketed top-N query to the exact SQL backend: \
                         the local executor cannot yet reconstruct an exact partial bucket"
                    );
                    punted_queries.push(PuntedQuery {
                        query: query_string.clone(),
                    });
                    capability_routed_query_ids.insert(query_id.clone());
                    continue;
                }
            }
            // A lag transition is defined by the predecessor inside the
            // requested window. When that window advances more frequently
            // than its full range, the current local transition stream cannot
            // remove the old boundary event or recover the new predecessor
            // exactly from aggregate panes. Route this capability gap through
            // the planner instead of allowing an unplanned runtime fallback.
            let ordered_transition_supported = parse_lag_transition_query(query_string)
                .is_some_and(|transition| supports_ordered_transition_summary(&transition));
            if looks_like_lag_transition_sql(query_string)
                && recurring_composite_needs_exact_backend(&cadence)
                && !ordered_transition_supported
            {
                tracing::warn!(
                    query = %query_string,
                    cadence_ms = cadence.effective_repetition_ms,
                    range_ms = cadence.shortest_required_duration_ms.unwrap_or_default(),
                    "routing recurring lag-transition query to the exact SQL backend: \
                     the local transition executor cannot yet reconstruct exact moving-window \
                     boundaries from shared physical panes"
                );
                punted_queries.push(PuntedQuery {
                    query: query_string.clone(),
                });
                capability_routed_query_ids.insert(query_id.clone());
                continue;
            }
            // Compose edge derivation with value aggregation before the plain
            // edge handler binds the aggregate to the base event table.
            if let Some(edge) =
                sql_utilities::ast_matching::pattern_rewrites::parse_arrayzip_edge_explode_query(
                    query_string,
                )
            {
                let surrogate =
                    sql_utilities::ast_matching::pattern_rewrites::build_token_explode_surrogate(
                        &edge,
                    );
                let mut tables = config.tables.clone();
                for table in &mut tables {
                    if !table.metadata_columns.contains(&edge.label) {
                        table.metadata_columns.push(edge.label.clone());
                    }
                }
                let processor = SQLSingleQueryProcessor::new(
                    surrogate,
                    effective_repetition_ms,
                    opts.data_ingestion_interval_ms,
                    tables,
                    opts.streaming_engine,
                    config.sketch_parameters.clone(),
                    cleanup_policy,
                );
                if let Ok(Some((configs, cleanup, derived, rewritten, table))) =
                    processor.get_raw_value_agg_streaming_aggregation_configs(eval_time)
                {
                    if configs
                        .iter()
                        .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter))
                    {
                        computed_label_cols
                            .entry(edge.label)
                            .or_insert(ComputedLabelConfig {
                                r#type: "token_pair_explode".into(),
                                source_col: edge.source_col,
                                tokenizer: edge.tokenizer.clone(),
                                on_missing: Some("skip_sample".into()),
                                ..Default::default()
                            });
                        derived_value_cols
                            .entry(derived.metric_name.clone())
                            .or_insert(derived);
                        extra_tables.entry(table.name.clone()).or_insert(table);
                        let mut keys = Vec::new();
                        for cfg in configs {
                            let key = cfg.identifying_key();
                            keys.push((key.clone(), cleanup));
                            dedup_map.entry(key).or_insert(cfg);
                        }
                        query_keys_map.insert(rewritten, keys);
                        continue;
                    }
                }
            }
            // Bare-key HAVING (e.g. `SELECT prefix FROM ... GROUP BY
            // prefix HAVING count(*) = 1`): no aggregate anywhere in the
            // SELECT list, a hidden count drives the filter. Lowered to a
            // surrogate that DOES carry a real aggregate (`count(*) AS
            // __having_count__ ... HAVING __having_count__ <op> <n>`) and
            // planned through the ordinary classic single-aggregate +
            // HAVING path, registered with a template override so the
            // engine's structural matcher finds it; the engine drops the
            // hidden count column from the served output (see
            // handle_group_by_having_count_sql).
            if let Some(hm) = parse_group_by_having_count_query(query_string) {
                let surrogate = build_group_by_having_count_surrogate(&hm);
                let sub_processor = SQLSingleQueryProcessor::new(
                    surrogate.clone(),
                    effective_repetition_ms,
                    opts.data_ingestion_interval_ms,
                    config.tables.clone(),
                    opts.streaming_engine,
                    config.sketch_parameters.clone(),
                    cleanup_policy,
                );
                match sub_processor.get_streaming_aggregation_configs(eval_time) {
                    Ok((
                        configs,
                        cleanup_param,
                        stateful_transition,
                        template_override,
                        labels,
                    )) if configs
                        .iter()
                        .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter)) =>
                    {
                        if let Some(st) = stateful_transition {
                            stateful_transitions
                                .entry(st.metric_name.clone())
                                .or_insert(st);
                        }
                        for (label_name, cfg) in labels {
                            computed_label_cols.entry(label_name).or_insert(cfg);
                        }
                        let mut keys_for_query = Vec::new();
                        for config_item in configs {
                            let key = config_item.identifying_key();
                            keys_for_query.push((key.clone(), cleanup_param));
                            dedup_map.entry(key).or_insert(config_item);
                        }
                        let registered_query = template_override.unwrap_or(surrogate);
                        query_keys_map.insert(registered_query, keys_for_query);
                    }
                    Ok(_) => {
                        tracing::warn!(
                            query = %query_string,
                            "punting query: bare-key HAVING surrogate's WHERE clause \
                             contains a predicate the ingest-time spatial filter can't \
                             enforce; relying on the ClickHouse fallback for an exact \
                             answer instead of silently serving every row in the window"
                        );
                        punted_queries.push(PuntedQuery {
                            query: query_string.clone(),
                        });
                    }
                    Err(e) => {
                        tracing::warn!(
                            query = %query_string,
                            error = %e,
                            "punting query: bare-key HAVING surrogate couldn't be \
                             planned; relying on the ClickHouse fallback for an exact \
                             answer instead of aborting the whole planning run"
                        );
                        punted_queries.push(PuntedQuery {
                            query: query_string.clone(),
                        });
                    }
                }
                continue;
            }

            // Derived ratio (e.g. `countIf(op='W') / greatest(countIf(op='A'), 1)
            // AS ratio`, or `count(*) / 6.0 AS avg_per_hour`): one or two
            // aggregate expressions combined by division in the SELECT list.
            // Not a shape SQLQueryData can represent directly (it tracks one
            // aggregate), but its 1-2 underlying aggregates split into the
            // same independent single-aggregate surrogates multi-aggregate
            // uses below - only the ratio arithmetic (and, if present, the
            // `<alias>+<alias> <op> <n>` HAVING) is genuinely new, and both
            // are computed at serve time from the surrogates' joined results
            // (see handle_derived_ratio_sql in the query engine). Checked
            // before the multi-aggregate branch since a ratio's SELECT list
            // would otherwise also satisfy multi-aggregate's "2+ aggregate
            // expressions" shape and be mis-split there instead (losing the
            // division and any HAVING).
            if let Some(rm) = parse_derived_ratio_query(query_string) {
                let surrogates = build_derived_ratio_surrogates(&rm);
                // Keep computed GROUP BY handling identical to the sibling
                // multi-aggregate path below. q506, for example, groups by
                // `splitByChar(' ', as_path)[-1] AS origin_asn`; after the
                // ratio is split into count/cardinality surrogates, both read
                // `origin_asn` as an ingest-materialized metadata label.
                let ratio_tables = if let Some((alias, label_type, source_col, tokenizer, select)) =
                    &rm.computed_group_by
                {
                    computed_label_cols
                        .entry(alias.clone())
                        .or_insert(ComputedLabelConfig {
                            r#type: label_type.to_string(),
                            source_col: source_col.clone(),
                            tokenizer: tokenizer.clone(),
                            filter_regex: None,
                            select: select.clone(),
                            on_missing: Some("skip_sample".to_string()),
                        });
                    config
                        .tables
                        .iter()
                        .map(|table| {
                            let mut table = table.clone();
                            if !table.metadata_columns.iter().any(|column| column == alias) {
                                table.metadata_columns.push(alias.clone());
                            }
                            table
                        })
                        .collect()
                } else {
                    config.tables.clone()
                };
                let mut per_surrogate_results = Vec::new();
                let mut plan_failed = false;
                for surrogate in surrogates {
                    let sub_processor = SQLSingleQueryProcessor::new(
                        surrogate.clone(),
                        effective_repetition_ms,
                        opts.data_ingestion_interval_ms,
                        ratio_tables.clone(),
                        opts.streaming_engine,
                        config.sketch_parameters.clone(),
                        cleanup_policy,
                    );

                    match sub_processor.get_streaming_aggregation_configs(eval_time) {
                        Ok(result)
                            if result
                                .0
                                .iter()
                                .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter)) =>
                        {
                            per_surrogate_results.push((surrogate, result));
                        }
                        Ok(_) => {
                            tracing::warn!(
                                query = %query_string,
                                surrogate = %surrogate,
                                "punting derived-ratio query: a split-out surrogate's \
                                 WHERE clause contains a predicate the ingest-time \
                                 spatial filter can't enforce; relying on the \
                                 ClickHouse fallback for an exact answer instead of \
                                 silently serving every row in the window"
                            );
                            plan_failed = true;
                            break;
                        }
                        Err(e) => {
                            tracing::warn!(
                                query = %query_string,
                                surrogate = %surrogate,
                                error = %e,
                                "punting derived-ratio query: one of its split-out \
                                 single-aggregate surrogates couldn't be planned; \
                                 relying on the ClickHouse fallback for an exact \
                                 answer instead of a partial precompute"
                            );
                            plan_failed = true;
                            break;
                        }
                    }
                }

                if plan_failed {
                    punted_queries.push(PuntedQuery {
                        query: query_string.clone(),
                    });
                    continue;
                }

                for (
                    surrogate,
                    (configs, cleanup_param, stateful_transition, template_override, labels),
                ) in per_surrogate_results
                {
                    if let Some(st) = stateful_transition {
                        stateful_transitions
                            .entry(st.metric_name.clone())
                            .or_insert(st);
                    }
                    for (label_name, cfg) in labels {
                        computed_label_cols.entry(label_name).or_insert(cfg);
                    }

                    let mut keys_for_query = Vec::new();
                    for config_item in configs {
                        let key = config_item.identifying_key();
                        keys_for_query.push((key.clone(), cleanup_param));
                        dedup_map.entry(key).or_insert(config_item);
                    }
                    let registered_query = template_override.unwrap_or(surrogate);
                    query_keys_map.insert(registered_query, keys_for_query);
                }
                continue;
            }

            // Grand-total percentage (e.g. `round(count(*) * 100.0 /
            // sum(count(*)) OVER (), 2) AS pct`): an aggregate-of-aggregate
            // window function, but a specific one - an empty `OVER ()` over
            // the SAME aggregate as the exposed column means "this row's
            // share of everyone's total", answerable from a single
            // classic-shape surrogate with no ingest-time work at all - the
            // total is just the sum of that surrogate's own per-key results,
            // computed at serve time (see handle_grand_total_pct_sql).
            // Checked before multi-aggregate since its round(...) item would
            // otherwise also look like "another aggregate expression" there
            // and get mis-split.
            if let Some(gm) = parse_grand_total_pct_query(query_string) {
                let surrogate = build_grand_total_pct_surrogate(&gm);
                let sub_processor = SQLSingleQueryProcessor::new(
                    surrogate.clone(),
                    effective_repetition_ms,
                    opts.data_ingestion_interval_ms,
                    config.tables.clone(),
                    opts.streaming_engine,
                    config.sketch_parameters.clone(),
                    cleanup_policy,
                );
                match sub_processor.get_streaming_aggregation_configs(eval_time) {
                    Ok((
                        configs,
                        cleanup_param,
                        stateful_transition,
                        template_override,
                        labels,
                    )) if configs
                        .iter()
                        .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter)) =>
                    {
                        if let Some(st) = stateful_transition {
                            stateful_transitions
                                .entry(st.metric_name.clone())
                                .or_insert(st);
                        }
                        for (label_name, cfg) in labels {
                            computed_label_cols.entry(label_name).or_insert(cfg);
                        }
                        let mut keys_for_query = Vec::new();
                        for config_item in configs {
                            let key = config_item.identifying_key();
                            keys_for_query.push((key.clone(), cleanup_param));
                            dedup_map.entry(key).or_insert(config_item);
                        }
                        let registered_query = template_override.unwrap_or(surrogate);
                        query_keys_map.insert(registered_query, keys_for_query);
                    }
                    Ok(_) => {
                        tracing::warn!(
                            query = %query_string,
                            "punting query: grand-total-percentage surrogate's WHERE \
                             clause contains a predicate the ingest-time spatial \
                             filter can't enforce; relying on the ClickHouse fallback \
                             for an exact answer instead of silently serving every \
                             row in the window"
                        );
                        punted_queries.push(PuntedQuery {
                            query: query_string.clone(),
                        });
                    }
                    Err(e) => {
                        tracing::warn!(
                            query = %query_string,
                            error = %e,
                            "punting query: grand-total-percentage surrogate couldn't \
                             be planned; relying on the ClickHouse fallback for an \
                             exact answer instead of aborting the whole planning run"
                        );
                        punted_queries.push(PuntedQuery {
                            query: query_string.clone(),
                        });
                    }
                }
                continue;
            }

            // Running total (e.g. `sum(cnt) OVER (ORDER BY cnt DESC) AS
            // running_total` over a subquery that's itself the plain
            // classic single-aggregate shape): same reasoning as
            // grand-total-pct just above - no ingest-time work needed, the
            // inner subquery IS the surrogate verbatim, and the cumulative
            // sum is computed at serve time by sorting its own results into
            // the window's ORDER BY (see handle_running_total_sql). Checked
            // alongside grand-total-pct, before multi-aggregate, for the
            // same "would otherwise be mis-split" reason.
            if let Some(rm) = parse_running_total_query(query_string) {
                if recurring_composite_needs_exact_backend(&cadence) {
                    tracing::warn!(
                        query = %query_string,
                        cadence_ms = cadence.effective_repetition_ms,
                        range_ms = cadence.shortest_required_duration_ms.unwrap_or_default(),
                        "routing recurring running-total query to the exact SQL backend: \
                         the local composite executor cannot yet reconstruct an exact \
                         sub-window from shared physical panes"
                    );
                    punted_queries.push(PuntedQuery {
                        query: query_string.clone(),
                    });
                    capability_routed_query_ids.insert(query_id.clone());
                    continue;
                }
                let surrogate = build_running_total_surrogate(&rm);
                let sub_processor = SQLSingleQueryProcessor::new(
                    surrogate.clone(),
                    effective_repetition_ms,
                    opts.data_ingestion_interval_ms,
                    config.tables.clone(),
                    opts.streaming_engine,
                    config.sketch_parameters.clone(),
                    cleanup_policy,
                );
                match sub_processor.get_streaming_aggregation_configs(eval_time) {
                    Ok((
                        configs,
                        cleanup_param,
                        stateful_transition,
                        template_override,
                        labels,
                    )) if configs
                        .iter()
                        .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter)) =>
                    {
                        if let Some(st) = stateful_transition {
                            stateful_transitions
                                .entry(st.metric_name.clone())
                                .or_insert(st);
                        }
                        for (label_name, cfg) in labels {
                            computed_label_cols.entry(label_name).or_insert(cfg);
                        }
                        let mut keys_for_query = Vec::new();
                        for config_item in configs {
                            let key = config_item.identifying_key();
                            keys_for_query.push((key.clone(), cleanup_param));
                            dedup_map.entry(key).or_insert(config_item);
                        }
                        let registered_query = template_override.unwrap_or(surrogate);
                        query_keys_map.insert(registered_query, keys_for_query);
                    }
                    Ok(_) => {
                        tracing::warn!(
                            query = %query_string,
                            "punting query: running-total surrogate's WHERE clause \
                             contains a predicate the ingest-time spatial filter \
                             can't enforce; relying on the ClickHouse fallback for \
                             an exact answer instead of silently serving every row \
                             in the window"
                        );
                        punted_queries.push(PuntedQuery {
                            query: query_string.clone(),
                        });
                    }
                    Err(e) => {
                        tracing::warn!(
                            query = %query_string,
                            error = %e,
                            "punting query: running-total surrogate couldn't be \
                             planned; relying on the ClickHouse fallback for an \
                             exact answer instead of aborting the whole planning run"
                        );
                        punted_queries.push(PuntedQuery {
                            query: query_string.clone(),
                        });
                    }
                }
                continue;
            }

            // Multi-aggregate queries (2+ aggregate expressions over one
            // GROUP BY, e.g. `count()` and `uniqExact(...)` side by side)
            // can't be represented as a single SQLQueryData - split into N
            // independent single-aggregate surrogates and plan + register
            // each one separately, so the query engine's ordinary
            // structural matcher (find_query_config_sql) can find each
            // surrogate directly at serve time. The engine reconstructs the
            // identical split from the raw incoming query
            // (handle_multi_aggregate_sql) and merges the N results back
            // into one row per group.
            if let Some(mm) = parse_multi_aggregate_query(query_string) {
                // Plan every surrogate before registering any of them - a
                // partial precompute (some aggregates real, one missing
                // because e.g. it aggregates a computed expression like
                // `length(splitByChar(...))` rather than a plain value
                // column) can never be merged into a correct answer, so a
                // single unplannable surrogate must punt the whole original
                // query, not just drop that one piece silently.
                let mut surrogates = build_multi_aggregate_surrogates(&mm);
                let mut composite_candidate_surrogate = None;

                // An approximate multi-aggregate ordered by one exposed
                // count alias is a composite top-k, not N unrelated exact
                // counts. Preserve ORDER BY/LIMIT on the ranking branch so
                // the ordinary single-query planner provisions a
                // CountMinSketchWithHeap for candidate generation. The
                // serving engine uses that bounded candidate set and probes
                // the remaining exact countIf branches only for those keys.
                // q026 is the motivating shape.
                if qg.controller_options.accuracy_sla > 0.0
                    && qg.controller_options.accuracy_sla < 1.0
                {
                    let (order_by, limit) = parse_order_by_and_limit(&mm.order_by_and_limit);
                    // A trailing GROUP BY key is only a deterministic
                    // tie-breaker, not another ranking metric. Preserve it
                    // for final rendering while provisioning the heap from
                    // the first descending aggregate alias. q507 uses
                    // `ORDER BY total_updates DESC, prefix`.
                    let deterministic_group_tiebreakers = order_by.iter().skip(1).all(|item| {
                        mm.group_by_cols
                            .iter()
                            .any(|column| column.trim() == item.column)
                    });
                    if !order_by.is_empty()
                        && !order_by[0].ascending
                        && deterministic_group_tiebreakers
                    {
                        if let Some(limit) = limit {
                            let ranking_alias = &order_by[0].column;
                            if let Some(index) = mm.aggregate_exprs.iter().position(|expression| {
                                let lower = expression.to_ascii_lowercase();
                                let alias = ranking_alias.to_ascii_lowercase();
                                lower
                                    .rfind(" as ")
                                    .is_some_and(|position| lower[position + 4..].trim() == alias)
                            }) {
                                // HAVING is evaluated only after the sibling
                                // aggregate branches are joined. Provision a
                                // larger ranking heap for this shape so raw
                                // heavy hitters rejected by HAVING do not
                                // crowd out the requested number of qualified
                                // results. With the default 4x heap policy,
                                // 16x here yields the 64x candidate budget the
                                // serving join consumes. Ordinary top-k
                                // queries keep their original compact heap.
                                let planning_limit = if mm.having.is_empty() {
                                    limit
                                } else {
                                    limit.saturating_mul(16)
                                };
                                surrogates[index].push_str(&format!(
                                    " ORDER BY {} DESC LIMIT {}",
                                    ranking_alias, planning_limit
                                ));
                                composite_candidate_surrogate = Some(surrogates[index].clone());
                            }
                        }
                    }
                }

                // A computed-expression GROUP BY key (q091's
                // `length(splitByChar(' ', as_path)) AS path_len`) needs
                // its alias registered as a real metadata column BEFORE
                // any per-aggregate surrogate is planned - every surrogate
                // references it bare (`SELECT path_len, ... GROUP BY
                // path_len`), same as
                // get_computed_group_by_streaming_aggregation_configs's
                // single-aggregate treatment, just applied once here for
                // every surrogate in the split rather than the query as a
                // whole.
                let multi_agg_tables =
                    if let Some((alias, label_type, source_col, tokenizer, select)) =
                        &mm.computed_group_by
                    {
                        computed_label_cols
                            .entry(alias.clone())
                            .or_insert(ComputedLabelConfig {
                                r#type: label_type.to_string(),
                                source_col: source_col.clone(),
                                tokenizer: tokenizer.clone(),
                                filter_regex: None,
                                select: select.clone(),
                                on_missing: Some("skip_sample".to_string()),
                            });
                        config
                            .tables
                            .iter()
                            .map(|t| {
                                let mut t = t.clone();
                                if !t.metadata_columns.iter().any(|c| c == alias) {
                                    t.metadata_columns.push(alias.clone());
                                }
                                t
                            })
                            .collect()
                    } else {
                        config.tables.clone()
                    };

                let mut per_surrogate_results = Vec::new();
                let mut plan_failed = false;
                for surrogate in surrogates {
                    let sub_processor = SQLSingleQueryProcessor::new(
                        surrogate.clone(),
                        effective_repetition_ms,
                        opts.data_ingestion_interval_ms,
                        multi_agg_tables.clone(),
                        opts.streaming_engine,
                        config.sketch_parameters.clone(),
                        cleanup_policy,
                    );

                    // min/max/sum/avg over a column that's real but not a
                    // declared value column (e.g. `min(timestamp)`) needs
                    // its own derived-value virtual table - see
                    // get_raw_value_agg_streaming_aggregation_configs's doc
                    // comment. Tried first, before the ordinary path below,
                    // since the ordinary path would otherwise reject the
                    // column outright with InvalidValueCol.
                    if let Ok(Some((
                        configs,
                        cleanup_param,
                        derived_value_config,
                        inner_surrogate,
                        derived_table,
                    ))) =
                        sub_processor.get_raw_value_agg_streaming_aggregation_configs(eval_time)
                    {
                        if configs
                            .iter()
                            .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter))
                        {
                            derived_value_cols
                                .entry(derived_value_config.metric_name.clone())
                                .or_insert(derived_value_config);
                            extra_tables
                                .entry(derived_table.name.clone())
                                .or_insert(derived_table);
                            per_surrogate_results.push((
                                surrogate,
                                (
                                    configs,
                                    cleanup_param,
                                    None,
                                    Some(inner_surrogate),
                                    Vec::new(),
                                ),
                            ));
                            continue;
                        }
                    }

                    // Same idea, one layer further out: MIN/MAX/SUM/AVG/
                    // uniqExact over a *computed* expression (e.g.
                    // `avg(length(splitByChar(' ', as_path)))`) rather than
                    // a bare column - see
                    // get_computed_value_agg_streaming_aggregation_configs's
                    // doc comment. Tried right after the bare-column case
                    // above, for the same reason: the ordinary path below
                    // can't parse a computed expression as an aggregate
                    // argument at all.
                    if let Ok(Some((
                        configs,
                        cleanup_param,
                        derived_value_config,
                        computed_label,
                        inner_surrogate,
                        derived_table,
                    ))) = sub_processor
                        .get_computed_value_agg_streaming_aggregation_configs(eval_time)
                    {
                        if configs
                            .iter()
                            .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter))
                        {
                            let synthetic_label = derived_value_config.source_column.clone();
                            derived_value_cols
                                .entry(derived_value_config.metric_name.clone())
                                .or_insert(derived_value_config);
                            extra_tables
                                .entry(derived_table.name.clone())
                                .or_insert(derived_table);
                            per_surrogate_results.push((
                                surrogate,
                                (
                                    configs,
                                    cleanup_param,
                                    None,
                                    Some(inner_surrogate),
                                    vec![(synthetic_label, computed_label)],
                                ),
                            ));
                            continue;
                        }
                    }

                    // argMax(x, timestamp) / argMin(x, timestamp) - see
                    // get_arg_agg_streaming_aggregation_configs's doc
                    // comment. Its own placeholder-surrogate parse means it
                    // never collides with the two checks above (those bail
                    // immediately on a 2-argument aggregate).
                    if let Ok(Some((
                        configs,
                        cleanup_param,
                        derived_value_config,
                        registered,
                        derived_table,
                    ))) = sub_processor.get_arg_agg_streaming_aggregation_configs(eval_time)
                    {
                        if configs
                            .iter()
                            .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter))
                        {
                            derived_value_cols
                                .entry(derived_value_config.metric_name.clone())
                                .or_insert(derived_value_config);
                            extra_tables
                                .entry(derived_table.name.clone())
                                .or_insert(derived_table);
                            per_surrogate_results.push((
                                surrogate,
                                (configs, cleanup_param, None, Some(registered), Vec::new()),
                            ));
                            continue;
                        }
                    }

                    match sub_processor.get_streaming_aggregation_configs(eval_time) {
                        Ok(result)
                            if result
                                .0
                                .iter()
                                .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter)) =>
                        {
                            per_surrogate_results.push((surrogate, result));
                        }
                        Ok(_) => {
                            tracing::warn!(
                                query = %query_string,
                                surrogate = %surrogate,
                                "punting multi-aggregate query: a split-out surrogate's \
                                 WHERE clause contains a predicate the ingest-time \
                                 spatial filter can't enforce (only column = 'literal' \
                                 / != / IN are supported); relying on the ClickHouse \
                                 fallback for an exact answer instead of silently \
                                 serving every row in the window"
                            );
                            plan_failed = true;
                            break;
                        }
                        Err(e) => {
                            tracing::warn!(
                                query = %query_string,
                                surrogate = %surrogate,
                                error = %e,
                                "punting multi-aggregate query: one of its split-out \
                                 single-aggregate surrogates couldn't be planned; \
                                 relying on the ClickHouse fallback for an exact \
                                 answer instead of a partial precompute"
                            );
                            plan_failed = true;
                            break;
                        }
                    }
                }

                if plan_failed {
                    punted_queries.push(PuntedQuery {
                        query: query_string.clone(),
                    });
                    continue;
                }

                // The heap above is an internal candidate generator.  Keep
                // it physically distinct from an otherwise identical direct
                // top-k result state: the direct query exposes sketch scores,
                // while this branch joins candidates with exact payload
                // summaries.  In particular, q501 (one-hour, one-minute
                // cadence) must not borrow q507's candidate heap (six-hour,
                // five-minute cadence) merely because both rank prefix
                // COUNT(*).
                if let Some(candidate_surrogate) = &composite_candidate_surrogate {
                    if let Some((_, (configs, _, _, _, _))) = per_surrogate_results
                        .iter_mut()
                        .find(|(surrogate, _)| surrogate == candidate_surrogate)
                    {
                        for config in configs.iter_mut().filter(|config| {
                            config.aggregation_type == AggregationType::CountMinSketchWithHeap
                        }) {
                            config.parameters.insert(
                                COMPOSITE_CANDIDATE_PARAM.to_string(),
                                serde_json::Value::Bool(true),
                            );
                            config.parameters.insert(
                                "width".to_string(),
                                serde_json::Value::from(COMPOSITE_CANDIDATE_CMS_WIDTH),
                            );
                        }
                    }
                }

                for (
                    surrogate,
                    (configs, cleanup_param, stateful_transition, template_override, labels),
                ) in per_surrogate_results
                {
                    if let Some(st) = stateful_transition {
                        stateful_transitions
                            .entry(st.metric_name.clone())
                            .or_insert(st);
                    }
                    for (label_name, cfg) in labels {
                        computed_label_cols.entry(label_name).or_insert(cfg);
                    }

                    let mut keys_for_query = Vec::new();
                    for config_item in configs {
                        let key = config_item.identifying_key();
                        keys_for_query.push((key.clone(), cleanup_param));
                        dedup_map.entry(key).or_insert(config_item);
                    }
                    let registered_query = template_override.unwrap_or(surrogate);
                    query_keys_map.insert(registered_query, keys_for_query);
                }
                continue;
            }

            // Hidden-countIf HAVING (q113's "one exposed aggregate, HAVING
            // filters on countIf conditions never selected" shape) - see
            // HiddenCountifHavingMatch's doc comment. Same split-into-
            // independent-surrogates idea as multi-aggregate above, but
            // every surrogate here is always a trivial count()-shaped
            // aggregate (the exposed one, or a countIf folded into WHERE),
            // so it goes straight through the generic classic path with no
            // need for the raw/computed-value-agg or arg-agg early tries.
            if let Some(hm) = parse_hidden_countif_having_query(query_string) {
                let surrogates = build_hidden_countif_having_surrogates(&hm);
                let mut per_surrogate_results = Vec::new();
                let mut plan_failed = false;
                for surrogate in surrogates {
                    let sub_processor = SQLSingleQueryProcessor::new(
                        surrogate.clone(),
                        effective_repetition_ms,
                        opts.data_ingestion_interval_ms,
                        config.tables.clone(),
                        opts.streaming_engine,
                        config.sketch_parameters.clone(),
                        cleanup_policy,
                    );
                    match sub_processor.get_streaming_aggregation_configs(eval_time) {
                        Ok(result)
                            if result
                                .0
                                .iter()
                                .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter)) =>
                        {
                            per_surrogate_results.push((surrogate, result));
                        }
                        _ => {
                            tracing::warn!(
                                query = %query_string,
                                surrogate = %surrogate,
                                "punting hidden-countIf-HAVING query: a split-out \
                                 surrogate couldn't be planned or has an unenforceable \
                                 WHERE clause; relying on the ClickHouse fallback for an \
                                 exact answer instead of a partial precompute"
                            );
                            plan_failed = true;
                            break;
                        }
                    }
                }

                if plan_failed {
                    punted_queries.push(PuntedQuery {
                        query: query_string.clone(),
                    });
                    continue;
                }

                for (
                    surrogate,
                    (configs, cleanup_param, stateful_transition, template_override, labels),
                ) in per_surrogate_results
                {
                    if let Some(st) = stateful_transition {
                        stateful_transitions
                            .entry(st.metric_name.clone())
                            .or_insert(st);
                    }
                    for (label_name, cfg) in labels {
                        computed_label_cols.entry(label_name).or_insert(cfg);
                    }
                    let mut keys_for_query = Vec::new();
                    for config_item in configs {
                        let key = config_item.identifying_key();
                        keys_for_query.push((key.clone(), cleanup_param));
                        dedup_map.entry(key).or_insert(config_item);
                    }
                    let registered_query = template_override.unwrap_or(surrogate);
                    query_keys_map.insert(registered_query, keys_for_query);
                }
                continue;
            }

            // Two-stage histogram (q078's "how many prefixes had N
            // updates" shape) - see TwoStageHistogramMatch's doc comment.
            // Only the INNER query is a real precompute; it's an entirely
            // ordinary classic single-aggregate GROUP BY, registered as
            // itself with no special handling. The outer re-aggregation
            // happens purely at serve time (see
            // handle_two_stage_histogram_sql), reading the inner query's
            // own result set - nothing further to register for it here.
            if let Some(hm) = parse_two_stage_histogram_query(query_string) {
                if recurring_composite_needs_exact_backend(&cadence) {
                    tracing::warn!(
                        query = %query_string,
                        cadence_ms = cadence.effective_repetition_ms,
                        range_ms = cadence.shortest_required_duration_ms.unwrap_or_default(),
                        "routing recurring two-stage histogram to the exact SQL backend: \
                         the local composite executor cannot yet reconstruct an exact \
                         sub-window from shared physical panes"
                    );
                    punted_queries.push(PuntedQuery {
                        query: query_string.clone(),
                    });
                    capability_routed_query_ids.insert(query_id.clone());
                    continue;
                }
                let inner_surrogate = build_two_stage_histogram_inner_surrogate(&hm);
                let sub_processor = SQLSingleQueryProcessor::new(
                    inner_surrogate.clone(),
                    effective_repetition_ms,
                    opts.data_ingestion_interval_ms,
                    config.tables.clone(),
                    opts.streaming_engine,
                    config.sketch_parameters.clone(),
                    cleanup_policy,
                );
                match sub_processor.get_streaming_aggregation_configs(eval_time) {
                    Ok((
                        configs,
                        cleanup_param,
                        stateful_transition,
                        template_override,
                        labels,
                    )) if configs
                        .iter()
                        .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter)) =>
                    {
                        if let Some(st) = stateful_transition {
                            stateful_transitions
                                .entry(st.metric_name.clone())
                                .or_insert(st);
                        }
                        for (label_name, cfg) in labels {
                            computed_label_cols.entry(label_name).or_insert(cfg);
                        }
                        let mut keys_for_query = Vec::new();
                        for config_item in configs {
                            let key = config_item.identifying_key();
                            keys_for_query.push((key.clone(), cleanup_param));
                            dedup_map.entry(key).or_insert(config_item);
                        }
                        let registered_query = template_override.unwrap_or(inner_surrogate);
                        query_keys_map.insert(registered_query, keys_for_query);
                    }
                    _ => {
                        tracing::warn!(
                            query = %query_string,
                            surrogate = %inner_surrogate,
                            "punting two-stage-histogram query: its inner surrogate \
                             couldn't be planned or has an unenforceable WHERE clause; \
                             relying on the ClickHouse fallback for an exact answer"
                        );
                        punted_queries.push(PuntedQuery {
                            query: query_string.clone(),
                        });
                    }
                }
                continue;
            }

            // Weekly MOAS histogram (q133's "how many prefixes were MOAS'd
            // each week" shape) - see WeeklyMoasHistogramMatch's doc
            // comment. Only the inner query is a real precompute (MOAS
            // generalized with a weekly-bucket grouping dimension); the
            // outer histogram is computed at serve time from its result
            // set - see handle_weekly_moas_histogram_sql.
            if let Some(wm) = parse_weekly_moas_histogram_query(query_string) {
                let processor_for_weekly_moas = SQLSingleQueryProcessor::new(
                    query_string.clone(),
                    effective_repetition_ms,
                    opts.data_ingestion_interval_ms,
                    config.tables.clone(),
                    opts.streaming_engine,
                    config.sketch_parameters.clone(),
                    cleanup_policy,
                );
                match processor_for_weekly_moas
                    .get_weekly_moas_histogram_streaming_aggregation_configs(eval_time)
                {
                    Ok((
                        configs,
                        cleanup_param,
                        stateful_transition,
                        template_override,
                        labels,
                    )) if configs
                        .iter()
                        .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter)) =>
                    {
                        if let Some(st) = stateful_transition {
                            stateful_transitions
                                .entry(st.metric_name.clone())
                                .or_insert(st);
                        }
                        for (label_name, cfg) in labels {
                            computed_label_cols.entry(label_name).or_insert(cfg);
                        }
                        let inner_surrogate = build_weekly_moas_histogram_inner_surrogate(&wm);
                        let mut keys_for_query = Vec::new();
                        for config_item in configs {
                            let key = config_item.identifying_key();
                            keys_for_query.push((key.clone(), cleanup_param));
                            dedup_map.entry(key).or_insert(config_item);
                        }
                        let registered_query = template_override.unwrap_or(inner_surrogate);
                        query_keys_map.insert(registered_query, keys_for_query);
                    }
                    _ => {
                        tracing::warn!(
                            query = %query_string,
                            "punting weekly-MOAS-histogram query: its inner surrogate \
                             couldn't be planned or has an unenforceable WHERE clause; \
                             relying on the ClickHouse fallback for an exact answer"
                        );
                        punted_queries.push(PuntedQuery {
                            query: query_string.clone(),
                        });
                    }
                }
                continue;
            }

            // Lag-gap (e.g. `dateDiff('second', lagInFrame(timestamp) OVER
            // (PARTITION BY peer_ip ORDER BY timestamp), timestamp) AS gap`,
            // then `quantile(0.5)(gap)` outside): dispatched here rather
            // than through the shared SQLSingleQueryProcessor::
            // get_streaming_aggregation_configs path every other mechanism
            // uses, because it needs to register a whole new virtual table
            // for the derived "gap" metric (so it resolves as a real value
            // column both now and when the engine re-parses the surrogate
            // at serve time) - see get_lag_gap_streaming_aggregation_configs's
            // doc comment for why that doesn't fit the shared return type.
            if looks_like_lag_gap_sql(query_string) {
                let sub_processor = SQLSingleQueryProcessor::new(
                    query_string.clone(),
                    effective_repetition_ms,
                    opts.data_ingestion_interval_ms,
                    config.tables.clone(),
                    opts.streaming_engine,
                    config.sketch_parameters.clone(),
                    cleanup_policy,
                );
                match sub_processor.get_lag_gap_streaming_aggregation_configs(eval_time) {
                    Ok((configs, cleanup_param, stateful_transition, surrogate, derived_table))
                        if configs
                            .iter()
                            .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter)) =>
                    {
                        if let Some(st) = stateful_transition {
                            stateful_transitions
                                .entry(st.metric_name.clone())
                                .or_insert(st);
                        }
                        extra_tables
                            .entry(derived_table.name.clone())
                            .or_insert(derived_table);

                        let mut keys_for_query = Vec::new();
                        for config_item in configs {
                            let key = config_item.identifying_key();
                            keys_for_query.push((key.clone(), cleanup_param));
                            dedup_map.entry(key).or_insert(config_item);
                        }
                        query_keys_map.insert(surrogate, keys_for_query);
                    }
                    Ok(_) => {
                        tracing::warn!(
                            query = %query_string,
                            "punting query: lag-gap surrogate's WHERE clause contains \
                             a predicate the ingest-time spatial filter can't enforce; \
                             relying on the ClickHouse fallback for an exact answer \
                             instead of silently serving every row in the window"
                        );
                        punted_queries.push(PuntedQuery {
                            query: query_string.clone(),
                        });
                    }
                    Err(e) => {
                        tracing::warn!(
                            query = %query_string,
                            error = %e,
                            "punting query: lag-gap surrogate couldn't be planned; \
                             relying on the ClickHouse fallback for an exact answer \
                             instead of aborting the whole planning run"
                        );
                        punted_queries.push(PuntedQuery {
                            query: query_string.clone(),
                        });
                    }
                }
                continue;
            }

            // Correlated IN/NOT IN subquery (q089/q129/q141/q160's "outer
            // query filtered by set membership in an independently-
            // summarizable inner query" shape) - see
            // CorrelatedInSubqueryMatch's doc comment. Neither half needs
            // a new planning mechanism: each is registered exactly as if
            // it had been submitted as its own standalone query - arg_agg
            // tried first (only q160's argMax outer needs it), falling
            // back to the generic classic path (which already covers
            // plain GROUP BY aggregates, SELECT DISTINCT, and top-k
            // internally). See handle_correlated_in_subquery_sql in the
            // query engine for the serve-time join.
            if let Some(cm) = parse_correlated_in_subquery_query(query_string) {
                if correlated_membership_needs_exact_backend(&cm.inner_query) {
                    tracing::warn!(
                        query = %query_string,
                        inner = %cm.inner_query,
                        "routing computed-origin correlated membership query to the exact \
                         SQL backend: the local semi-join cannot yet reconstruct the \
                         independently shared computed-label residual"
                    );
                    punted_queries.push(PuntedQuery {
                        query: query_string.clone(),
                    });
                    capability_routed_query_ids.insert(query_id.clone());
                    continue;
                }
                let mut register_half = |text: String| -> bool {
                    let sub_processor = SQLSingleQueryProcessor::new(
                        text.clone(),
                        effective_repetition_ms,
                        opts.data_ingestion_interval_ms,
                        config.tables.clone(),
                        opts.streaming_engine,
                        config.sketch_parameters.clone(),
                        cleanup_policy,
                    );

                    if let Ok(Some((
                        configs,
                        cleanup_param,
                        derived_value_config,
                        registered,
                        derived_table,
                    ))) = sub_processor.get_arg_agg_streaming_aggregation_configs(eval_time)
                    {
                        if configs
                            .iter()
                            .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter))
                        {
                            derived_value_cols
                                .entry(derived_value_config.metric_name.clone())
                                .or_insert(derived_value_config);
                            extra_tables
                                .entry(derived_table.name.clone())
                                .or_insert(derived_table);
                            let mut keys_for_query = Vec::new();
                            for config_item in configs {
                                let key = config_item.identifying_key();
                                keys_for_query.push((key.clone(), cleanup_param));
                                dedup_map.entry(key).or_insert(config_item);
                            }
                            query_keys_map.insert(registered, keys_for_query);
                            return true;
                        }
                    }

                    match sub_processor.get_streaming_aggregation_configs(eval_time) {
                        Ok((
                            configs,
                            cleanup_param,
                            stateful_transition,
                            template_override,
                            labels,
                        )) if configs
                            .iter()
                            .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter)) =>
                        {
                            if let Some(st) = stateful_transition {
                                stateful_transitions
                                    .entry(st.metric_name.clone())
                                    .or_insert(st);
                            }
                            for (label_name, cfg) in labels {
                                computed_label_cols.entry(label_name).or_insert(cfg);
                            }
                            let mut keys_for_query = Vec::new();
                            for config_item in configs {
                                let key = config_item.identifying_key();
                                keys_for_query.push((key.clone(), cleanup_param));
                                dedup_map.entry(key).or_insert(config_item);
                            }
                            let registered_query = template_override.unwrap_or(text);
                            query_keys_map.insert(registered_query, keys_for_query);
                            true
                        }
                        _ => false,
                    }
                };

                let outer_ok = register_half(cm.outer_query.clone());
                let inner_ok = register_half(cm.inner_query.clone());
                if !outer_ok || !inner_ok {
                    tracing::warn!(
                        query = %query_string,
                        outer = %cm.outer_query,
                        inner = %cm.inner_query,
                        outer_ok = outer_ok,
                        inner_ok = inner_ok,
                        "punting correlated-IN-subquery query: one half (outer or \
                         inner) couldn't be planned; relying on the ClickHouse \
                         fallback for an exact answer instead of a partial precompute"
                    );
                    punted_queries.push(PuntedQuery {
                        query: query_string.clone(),
                    });
                }
                continue;
            }

            let processor = SQLSingleQueryProcessor::new(
                query_string.clone(),
                effective_repetition_ms,
                opts.data_ingestion_interval_ms,
                config.tables.clone(),
                opts.streaming_engine,
                config.sketch_parameters.clone(),
                cleanup_policy,
            );

            // min/max/sum/avg over a column that's real but not a declared
            // value column (e.g. `min(timestamp)`, `avg(med)`) needs its own
            // derived-value virtual table - see
            // get_raw_value_agg_streaming_aggregation_configs's doc comment.
            // Tried before is_exact_only() below, which would otherwise
            // punt a no-GROUP-BY `min(timestamp)` as "no aggregate function"
            // before this mechanism ever got a chance to look at it.
            if let Ok(Some((
                configs,
                cleanup_param,
                derived_value_config,
                inner_surrogate,
                derived_table,
            ))) = processor.get_raw_value_agg_streaming_aggregation_configs(eval_time)
            {
                if configs
                    .iter()
                    .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter))
                {
                    derived_value_cols
                        .entry(derived_value_config.metric_name.clone())
                        .or_insert(derived_value_config);
                    extra_tables
                        .entry(derived_table.name.clone())
                        .or_insert(derived_table);
                    let mut keys_for_query = Vec::new();
                    for config_item in configs {
                        let key = config_item.identifying_key();
                        keys_for_query.push((key.clone(), cleanup_param));
                        dedup_map.entry(key).or_insert(config_item);
                    }
                    query_keys_map.insert(inner_surrogate, keys_for_query);
                    continue;
                }
            }

            // Same idea, one layer further out: MIN/MAX/SUM/AVG/uniqExact
            // over a *computed* expression (e.g. `uniqExact(toDate(timestamp))`)
            // rather than a bare column - see
            // get_computed_value_agg_streaming_aggregation_configs's doc
            // comment. Tried right after the bare-column case above, before
            // is_exact_only(), for the same reason.
            if let Ok(Some((
                configs,
                cleanup_param,
                derived_value_config,
                computed_label,
                inner_surrogate,
                derived_table,
            ))) = processor.get_computed_value_agg_streaming_aggregation_configs(eval_time)
            {
                if configs
                    .iter()
                    .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter))
                {
                    computed_label_cols
                        .entry(derived_value_config.source_column.clone())
                        .or_insert(computed_label);
                    derived_value_cols
                        .entry(derived_value_config.metric_name.clone())
                        .or_insert(derived_value_config);
                    extra_tables
                        .entry(derived_table.name.clone())
                        .or_insert(derived_table);
                    let mut keys_for_query = Vec::new();
                    for config_item in configs {
                        let key = config_item.identifying_key();
                        keys_for_query.push((key.clone(), cleanup_param));
                        dedup_map.entry(key).or_insert(config_item);
                    }
                    query_keys_map.insert(inner_surrogate, keys_for_query);
                    continue;
                }
            }

            // Computed GROUP BY key + an aggregate whose OWN value is ALSO
            // computed (q013/q187's `toDate(timestamp) AS day,
            // avg(length(splitByChar(...)))`) - see
            // get_computed_group_by_with_computed_value_streaming_aggregation_configs's
            // doc comment. Tried before the plain computed-group-by/
            // multi-aggregate checks below (neither handles this
            // combination alone).
            if let Ok(Some((
                configs,
                cleanup_param,
                derived_value_config,
                inner_surrogate,
                derived_table,
                computed_labels,
            ))) = processor
                .get_computed_group_by_with_computed_value_streaming_aggregation_configs(eval_time)
            {
                if configs
                    .iter()
                    .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter))
                {
                    for (col, label) in computed_labels {
                        computed_label_cols.entry(col).or_insert(label);
                    }
                    derived_value_cols
                        .entry(derived_value_config.metric_name.clone())
                        .or_insert(derived_value_config);
                    extra_tables
                        .entry(derived_table.name.clone())
                        .or_insert(derived_table);
                    let mut keys_for_query = Vec::new();
                    for config_item in configs {
                        let key = config_item.identifying_key();
                        keys_for_query.push((key.clone(), cleanup_param));
                        dedup_map.entry(key).or_insert(config_item);
                    }
                    query_keys_map.insert(inner_surrogate, keys_for_query);
                    continue;
                }
            }

            // Computed GROUP BY key + an aggregate over an ORDINARY column
            // that isn't registered as a value column (q012's
            // `toDate(timestamp) AS day, uniqExact(prefix)` - "prefix" is a
            // real metadata column, not a computed expression, so the
            // combined handler just above doesn't match it) - see
            // get_computed_group_by_with_raw_value_streaming_aggregation_configs's
            // doc comment for why the plain computed-group-by handler below
            // can't be trusted with this shape either.
            if let Ok(Some((
                configs,
                cleanup_param,
                derived_value_config,
                inner_surrogate,
                derived_table,
                computed_labels,
            ))) = processor
                .get_computed_group_by_with_raw_value_streaming_aggregation_configs(eval_time)
            {
                if configs
                    .iter()
                    .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter))
                {
                    for (col, label) in computed_labels {
                        computed_label_cols.entry(col).or_insert(label);
                    }
                    derived_value_cols
                        .entry(derived_value_config.metric_name.clone())
                        .or_insert(derived_value_config);
                    extra_tables
                        .entry(derived_table.name.clone())
                        .or_insert(derived_table);
                    let mut keys_for_query = Vec::new();
                    for config_item in configs {
                        let key = config_item.identifying_key();
                        keys_for_query.push((key.clone(), cleanup_param));
                        dedup_map.entry(key).or_insert(config_item);
                    }
                    query_keys_map.insert(inner_surrogate, keys_for_query);
                    continue;
                }
            }

            // argMax(x, timestamp) / argMin(x, timestamp) - see
            // get_arg_agg_streaming_aggregation_configs's doc comment.
            if let Ok(Some((
                configs,
                cleanup_param,
                derived_value_config,
                registered,
                derived_table,
            ))) = processor.get_arg_agg_streaming_aggregation_configs(eval_time)
            {
                if configs
                    .iter()
                    .all(|c| is_ingest_filter_fully_enforceable(&c.spatial_filter))
                {
                    derived_value_cols
                        .entry(derived_value_config.metric_name.clone())
                        .or_insert(derived_value_config);
                    extra_tables
                        .entry(derived_table.name.clone())
                        .or_insert(derived_table);
                    let mut keys_for_query = Vec::new();
                    for config_item in configs {
                        let key = config_item.identifying_key();
                        keys_for_query.push((key.clone(), cleanup_param));
                        dedup_map.entry(key).or_insert(config_item);
                    }
                    query_keys_map.insert(registered, keys_for_query);
                    continue;
                }
            }

            if processor.is_exact_only() {
                tracing::warn!(
                    query = %query_string,
                    "punting query: no aggregate function and no GROUP BY, so no \
                     precomputed summary can answer it; relying on the ClickHouse \
                     fallback (forward_unsupported_queries) for an exact answer"
                );
                punted_queries.push(PuntedQuery {
                    query: query_string.clone(),
                });
                continue;
            }

            if processor.has_unevaluable_where_subquery() {
                tracing::warn!(
                    query = %query_string,
                    "punting query: WHERE clause contains a nested SELECT the \
                     ingest-time spatial filter can't evaluate; relying on the \
                     ClickHouse fallback (forward_unsupported_queries) for an \
                     exact answer instead of building a summary against a \
                     filter that could never match correctly"
                );
                punted_queries.push(PuntedQuery {
                    query: query_string.clone(),
                });
                continue;
            }

            // Deliberately still `?`, not caught-and-punted: a failure here
            // can mean either "this SQL shape isn't recognized by any
            // pattern" (safe to punt) or "this query references a table/
            // column that doesn't exist in the config, or an invalid
            // window" (a real config bug that must surface loudly) - both
            // go through the exact same ControllerError::SqlParse /
            // PlannerError path with no way to tell them apart here, so a
            // blanket catch would silently hide genuine misconfigurations
            // (confirmed: it broke query_referencing_unknown_table_returns_error
            // and 3 sibling tests). Shapes we've specifically identified as
            // "recognized but structurally unplannable" get a proactive,
            // narrow is_exact_only() check instead (e.g. scalar_aggregate_
            // has_unusable_value_arg below) so they punt before ever
            // reaching this call.
            let (configs, cleanup_param, stateful_transition, template_override, labels) =
                processor.get_streaming_aggregation_configs(eval_time)?;

            // A calendar bucket may be recognized and materializable while
            // still being unable to cover this query's exact half-open time
            // range.  For example, January has 31 days, so a query grouped by
            // `toStartOfWeek` cannot be reconstructed from whole seven-day
            // states without a partial final week.  Route that capability gap
            // explicitly; do not let it surface later as a missing binding or
            // silently answer a different interval.
            if cadence
                .shortest_required_duration_ms
                .is_some_and(|duration| {
                    configs.iter().any(|config| {
                        config.window_size_ms > duration || duration % config.window_size_ms != 0
                    })
                })
            {
                tracing::warn!(
                    query = %query_string,
                    range_ms = cadence.shortest_required_duration_ms.unwrap_or_default(),
                    "routing query to the exact SQL backend: its requested interval is not an exact union of the recognized materialization intervals"
                );
                punted_queries.push(PuntedQuery {
                    query: query_string.clone(),
                });
                capability_routed_query_ids.insert(query_id.clone());
                continue;
            }

            if configs
                .iter()
                .any(|c| !is_ingest_filter_fully_enforceable(&c.spatial_filter))
            {
                tracing::warn!(
                    query = %query_string,
                    "punting query: WHERE clause contains a predicate the ingest-time \
                     spatial filter can't enforce (only column = 'literal' / != / IN \
                     are supported); relying on the ClickHouse fallback for an exact \
                     answer instead of silently serving every row in the window"
                );
                punted_queries.push(PuntedQuery {
                    query: query_string.clone(),
                });
                continue;
            }

            if let Some(st) = stateful_transition {
                stateful_transitions
                    .entry(st.metric_name.clone())
                    .or_insert(st);
            }
            for (label_name, cfg) in labels {
                computed_label_cols.entry(label_name).or_insert(cfg);
            }

            let mut keys_for_query = Vec::new();
            for config_item in configs {
                let key = config_item.identifying_key();
                keys_for_query.push((key.clone(), cleanup_param));
                dedup_map.entry(key).or_insert(config_item);
            }
            // Some query shapes (lagInFrame CTEs, MOAS's DISTINCT_SET) aren't
            // parseable by SQLPatternParser at all, so the raw query can never
            // be matched against at query time either - the surrogate that was
            // actually planned against must be what's registered here, or the
            // query-time matcher will never find this aggregation no matter
            // how correctly the runtime rewrites the incoming query.
            let registered_query = template_override.unwrap_or_else(|| query_string.clone());
            query_keys_map.insert(registered_query, keys_for_query);
        }
    }

    let mut original_queries: Vec<OriginalSqlQuery> = config
        .query_groups
        .iter()
        .enumerate()
        .filter(|(_, group)| group.execution != SQLQueryExecution::Backend)
        .flat_map(|(group_index, group)| {
            let group_id = group.id.unwrap_or((group_index + 1) as u32);
            group
                .queries
                .iter()
                .enumerate()
                .map(move |(query_index, sql)| OriginalSqlQuery {
                    query_id: if group.queries.len() == 1 {
                        format!("q{group_id:03}")
                    } else {
                        format!("q{group_id:03}_{}", query_index + 1)
                    },
                    sql: sql.clone(),
                })
        })
        .collect();

    if !capability_routed_query_ids.is_empty() {
        original_queries.retain(|query| !capability_routed_query_ids.contains(&query.query_id));
        temporal_cadence.retain(|cadence| !capability_routed_query_ids.contains(&cadence.query_id));
    }

    // Some recognition branches use the legacy SQL-text fallback list rather
    // than `capability_routed_query_ids` (for example unsupported calendar
    // buckets).  Such queries must remain in backend_routes.json, but they
    // must not be presented to maintained-state validation as local queries.
    // A query that was not explicitly punted remains subject to strict bundle
    // validation below.
    let legacy_backend_ids = remove_explicit_backend_queries(
        &mut original_queries,
        &mut temporal_cadence,
        &punted_queries,
    );
    if !legacy_backend_ids.is_empty() {
        tracing::info!(
            routed_queries = legacy_backend_ids.len(),
            "reconciled explicit exact-backend routes before local-plan validation"
        );
    }

    if let Some(greedy) = opts.greedy_physical {
        crate::sql::greedy_physical::optimize_sql_physical_plan(
            &mut dedup_map,
            &mut query_keys_map,
            greedy,
        );
    }

    // Dashboard templates commonly differ only in one literal resource
    // predicate (for example one prefix or peer ASN).  Share those physical
    // states before workload selection and temporal materialization so every
    // later cost/retention decision sees the actual, consolidated state set.
    let predicate_shared_states = crate::sql::predicate_sharing::lift_shared_literal_predicates(
        &mut dedup_map,
        &mut query_keys_map,
    );
    if predicate_shared_states > 0 {
        tracing::info!(
            removed_physical_states = predicate_shared_states,
            remaining_physical_states = dedup_map.len(),
            "lifted literal resource predicates into shared grouping dimensions"
        );
    }

    route_oversized_auto_exact_states(
        config,
        opts.workload_planner.as_ref(),
        &mut original_queries,
        &mut query_keys_map,
        &mut dedup_map,
        &mut temporal_cadence,
        &mut punted_queries,
    );

    let original_query_map =
        build_original_query_registration_map(&original_queries, &query_keys_map, &dedup_map);
    validate_original_query_registration_map(&original_queries, &original_query_map)
        .map_err(ControllerError::PlannerError)?;

    // Composite lowering can generate textually different registrations for
    // the same helper requirement. Once every original query has been
    // validated, registrations with no original owner are redundant planner
    // artifacts, not additional logical requirements. Keeping them caused
    // W3 to acquire an `unbound` requirement with a synthetic frequency and
    // exposed the legacy display-ID assignment collision.
    let redundant_registrations =
        prune_unowned_registrations(&mut query_keys_map, &mut dedup_map, &original_query_map);
    if redundant_registrations > 0 {
        tracing::info!(
            redundant_registrations,
            "removed validated helper registrations with no original-query owner"
        );
    }

    let temporal_contracts: Vec<_> = temporal_cadence
        .iter()
        .filter_map(|cadence| {
            cadence
                .shortest_required_duration_ms
                .map(|range_ms| TemporalQueryContract {
                    range_ms,
                    // A requested cadence coarser than the explicit range is
                    // capped by select_effective_repetition. Passing the
                    // uncapped value here made valid shorter ranges appear
                    // temporally infeasible and leaked u32::MAX into the
                    // serving-cost model as a pane count.
                    cadence_ms: cadence.effective_repetition_ms,
                    latency_slo_ms: 0,
                    max_panes_per_query: 64,
                })
        })
        .collect();
    if !temporal_contracts.is_empty() {
        let hierarchy = plan_workload_hierarchy(
            &temporal_contracts,
            opts.data_ingestion_interval_ms,
            &[60_000, 300_000, 900_000, 3_600_000, 21_600_000, 86_400_000],
            12,
        );
        let mut planned = hierarchy.query_plans.into_iter();
        for cadence in &mut temporal_cadence {
            if cadence.shortest_required_duration_ms.is_some() {
                cadence.hierarchical_window = planned.next();
            }
        }
    }

    let workload_selection = if let Some(workload) = &opts.workload_planner {
        if let Some(cadence) = temporal_cadence.iter().find(|cadence| {
            cadence
                .hierarchical_window
                .as_ref()
                .is_some_and(|plan| plan.estimated_worst_case_panes == u32::MAX)
        }) {
            return Err(ControllerError::PlannerError(format!(
                "query {} has no exact temporal cover; refusing to treat the infeasible sentinel as a pane count",
                cadence.query_id
            )));
        }
        let query_serving_profiles: HashMap<
            String,
            crate::sql::workload_optimizer::QueryServingProfile,
        > = temporal_cadence
            .iter()
            .map(|cadence| {
                let executions_per_cost_horizon = workload.estimates.query_frequency.max(0.0)
                    * workload.estimates.query_cost_horizon_ms.max(1) as f64
                    / cadence.effective_repetition_ms.max(1) as f64;
                let estimated_panes_per_execution = cadence
                    .hierarchical_window
                    .as_ref()
                    .map(|plan| plan.estimated_worst_case_panes)
                    .unwrap_or(1)
                    .max(1);
                (
                    cadence.query_id.clone(),
                    crate::sql::workload_optimizer::QueryServingProfile {
                        executions_per_cost_horizon,
                        estimated_panes_per_execution,
                    },
                )
            })
            .collect();
        let exact_query_ids: HashSet<String> = config
            .query_groups
            .iter()
            .enumerate()
            .filter(|(_, group)| {
                group.execution != SQLQueryExecution::Backend
                    && group.controller_options.accuracy_sla >= 1.0
            })
            .flat_map(|(group_index, group)| {
                let group_id = group.id.unwrap_or((group_index + 1) as u32);
                (0..group.queries.len()).map(move |query_index| {
                    original_query_id(group_id, query_index, group.queries.len())
                })
            })
            .collect();
        Some(crate::sql::workload_optimizer::optimize_sql_workload(
            &mut dedup_map,
            &mut query_keys_map,
            &computed_label_cols,
            &stateful_transitions,
            &derived_value_cols,
            &original_query_map,
            &exact_query_ids,
            &query_serving_profiles,
            workload,
        )?)
    } else {
        None
    };

    let temporal_binding_metadata = materialize_temporal_hierarchy(
        &mut dedup_map,
        &mut query_keys_map,
        &original_query_map,
        &temporal_cadence,
        cleanup_policy,
    );

    // Assign sequential IDs
    let mut id_map: HashMap<String, u32> = HashMap::new();
    for (idx, key) in dedup_map.keys().enumerate() {
        id_map.insert(key.clone(), idx as u32 + 1);
    }

    let mut logical_plan = build_sql_workload_logical_plan(
        &dedup_map,
        &query_keys_map,
        &id_map,
        &computed_label_cols,
        &stateful_transitions,
        &derived_value_cols,
        &original_queries,
        workload_selection,
    );
    logical_plan.temporal_cadence = temporal_cadence;
    if let Some(binding) = logical_plan
        .original_query_bindings
        .iter()
        .find(|b| !b.executable)
    {
        return Err(ControllerError::PlannerError(format!(
            "selected physical states cannot reconstruct original query {}: inputs={:?}",
            binding.query_id, binding.state_inputs
        )));
    }
    logical_plan.validation =
        validate_selected_workload_plan(&logical_plan, &dedup_map, &query_keys_map, &id_map)
            .map_err(ControllerError::PlannerError)?;
    let logical_plan_json = serde_json::to_value(&logical_plan)
        .map_err(|e| ControllerError::PlannerError(e.to_string()))?;

    let extra_tables_vec: Vec<TableDefinition> = extra_tables.values().cloned().collect();
    let streaming_yaml = build_sql_streaming_yaml(
        config,
        &dedup_map,
        &id_map,
        &stateful_transitions,
        &computed_label_cols,
        &derived_value_cols,
        &extra_tables_vec,
    )?;
    let extra_metadata_columns: Vec<String> = computed_label_cols.keys().cloned().collect();
    let inference_yaml = build_sql_inference_yaml(
        config,
        cleanup_policy,
        &query_keys_map,
        &id_map,
        &temporal_binding_metadata,
        &extra_metadata_columns,
        &extra_tables_vec,
    )?;

    Ok(GeneratorOutput {
        punted_queries,
        streaming_yaml,
        inference_yaml,
        logical_plan_json,
        aggregation_count: dedup_map.len(),
        query_count: query_keys_map.len(),
    })
}

/// `extra_metadata_columns` is every computed-label name the planner
/// auto-detected (e.g. "origin_asn") across the whole workload. It has to
/// land in the *emitted* tables list, not just be used locally while
/// building one query's aggregation config: this is the schema the engine
/// itself rebuilds from streaming_config.yaml/inference_config.yaml to
/// parse and match incoming queries at serve time. A computed label that's
/// valid enough to plan against but never makes it into this list is
/// invisible to the engine's own schema validation, so even a perfectly
/// rewritten runtime query fails the same "not present for metric" check
/// the planner would have hit without its own local augmentation.
/// `extra_tables` is every derived-metric virtual table the planner
/// auto-detected (currently just lag-gap's per-query "gap" table) - for the
/// same "the engine rebuilds its schema from this emitted list" reason
/// `extra_metadata_columns` above needs to land here, a derived table valid
/// enough to plan against but missing from this list is invisible to the
/// engine's own schema validation at serve time.
fn build_tables_yaml(
    config: &SQLControllerConfig,
    extra_metadata_columns: &[String],
    extra_tables: &[TableDefinition],
) -> Vec<YamlValue> {
    let table_to_yaml = |t: &TableDefinition, extra_metadata: &[String]| {
        let mut map = serde_yaml::Mapping::new();
        map.insert(
            YamlValue::String(KEY_NAME.to_string()),
            YamlValue::String(t.name.clone()),
        );
        map.insert(
            YamlValue::String(KEY_TIME_COLUMN.to_string()),
            YamlValue::String(t.time_column.clone()),
        );
        map.insert(
            YamlValue::String(KEY_VALUE_COLUMNS.to_string()),
            YamlValue::Sequence(
                t.value_columns
                    .iter()
                    .map(|c| YamlValue::String(c.clone()))
                    .collect(),
            ),
        );
        let mut metadata_columns: Vec<String> = t.metadata_columns.clone();
        for extra in extra_metadata {
            if !metadata_columns.iter().any(|c| c == extra) {
                metadata_columns.push(extra.clone());
            }
        }
        map.insert(
            YamlValue::String(KEY_METADATA_COLUMNS.to_string()),
            YamlValue::Sequence(
                metadata_columns
                    .iter()
                    .map(|c| YamlValue::String(c.clone()))
                    .collect(),
            ),
        );
        YamlValue::Mapping(map)
    };

    config
        .tables
        .iter()
        .map(|t| table_to_yaml(t, extra_metadata_columns))
        // Derived-metric tables are self-contained (their own metadata
        // columns already cover what they need, e.g. the partition column)
        // - the computed-label augmentation only applies to real,
        // user-configured tables.
        .chain(extra_tables.iter().map(|t| table_to_yaml(t, &[])))
        .collect()
}

fn build_sql_streaming_yaml(
    config: &SQLControllerConfig,
    dedup_map: &IndexMap<String, IntermediateAggConfig>,
    id_map: &HashMap<String, u32>,
    stateful_transitions: &IndexMap<String, StatefulTransitionConfig>,
    computed_label_cols: &IndexMap<String, ComputedLabelConfig>,
    derived_value_cols: &IndexMap<String, DerivedValueConfig>,
    extra_tables: &[TableDefinition],
) -> Result<YamlValue, ControllerError> {
    let aggregations: Vec<YamlValue> = dedup_map
        .iter()
        .map(|(key, cfg)| build_aggregation_entry(id_map[key], cfg))
        .collect();

    let mut root = serde_yaml::Mapping::new();
    root.insert(
        YamlValue::String(KEY_AGGREGATIONS.to_string()),
        YamlValue::Sequence(aggregations),
    );
    // Keep representation and durability visible in the generated plan. The
    // runtime can evolve its backend without changing query recognition.
    let mut metadata = WorkloadPlanMetadata::default();
    for (name, rule) in computed_label_cols {
        metadata.add_derived_representation(asap_types::workload_plan::DerivedRepresentation {
            name: name.clone(),
            operator: serde_json::to_string(rule)
                .map_err(|e| ControllerError::PlannerError(e.to_string()))?,
            source_columns: vec![rule.source_col.clone()],
            source_filter: String::new(),
            schema: "materialized_row_v1".into(),
            version: 1,
            fanout: matches!(rule.r#type.as_str(), "token_explode" | "token_pair_explode"),
            stateful: false,
            retention_policy: "derived_journal_when_enabled".into(),
            consumers: Vec::new(),
        });
    }
    for st in stateful_transitions.values() {
        metadata.add_derived_representation(asap_types::workload_plan::DerivedRepresentation {
            name: st.metric_name.clone(),
            operator: if st.gap_unit.is_some() {
                "inter_arrival_gap".into()
            } else {
                "stateful_transition".into()
            },
            source_columns: vec![st.state_column.clone()],
            source_filter: st.source_filter.clone(),
            schema: "decoded_sample_v1".into(),
            version: 1,
            fanout: false,
            stateful: true,
            retention_policy: "persist_emitted_events_not_internal_history".into(),
            consumers: Vec::new(),
        });
    }
    for (key, cfg) in dedup_map {
        metadata.add_maintained_representation(MetadataMaintainedRepresentation {
            aggregation_id: id_map[key] as u64,
            representation: cfg.aggregation_type.to_string(),
            statistic: cfg.aggregation_sub_type.clone(),
            source_filter: cfg.spatial_filter.clone(),
            grouping_labels: cfg.grouping_labels.labels.clone(),
            retention_policy: "summary_checkpoint".into(),
        });
    }
    root.insert(
        YamlValue::String("plan_metadata".to_string()),
        serde_yaml::to_value(metadata).map_err(|e| ControllerError::PlannerError(e.to_string()))?,
    );
    let extra_metadata_columns: Vec<String> = computed_label_cols.keys().cloned().collect();
    root.insert(
        YamlValue::String(KEY_TABLES.to_string()),
        YamlValue::Sequence(build_tables_yaml(
            config,
            &extra_metadata_columns,
            extra_tables,
        )),
    );

    if !stateful_transitions.is_empty() {
        let entries: Result<Vec<YamlValue>, ControllerError> = stateful_transitions
            .values()
            .map(|st| {
                serde_yaml::to_value(st).map_err(|e| ControllerError::PlannerError(e.to_string()))
            })
            .collect();
        root.insert(
            YamlValue::String("stateful_transitions".to_string()),
            YamlValue::Sequence(entries?),
        );
    }

    if !computed_label_cols.is_empty() {
        let mut labels_map = serde_yaml::Mapping::new();
        for (label_name, cfg) in computed_label_cols.iter() {
            let value = serde_yaml::to_value(cfg)
                .map_err(|e| ControllerError::PlannerError(e.to_string()))?;
            labels_map.insert(YamlValue::String(label_name.clone()), value);
        }
        root.insert(
            YamlValue::String("computed_label_cols".to_string()),
            YamlValue::Mapping(labels_map),
        );
    }

    if !derived_value_cols.is_empty() {
        let entries: Result<Vec<YamlValue>, ControllerError> = derived_value_cols
            .values()
            .map(|dv| {
                serde_yaml::to_value(dv).map_err(|e| ControllerError::PlannerError(e.to_string()))
            })
            .collect();
        root.insert(
            YamlValue::String("derived_value_cols".to_string()),
            YamlValue::Sequence(entries?),
        );
    }

    Ok(YamlValue::Mapping(root))
}

fn build_sql_inference_yaml(
    config: &SQLControllerConfig,
    cleanup_policy: CleanupPolicy,
    query_keys_map: &IndexMap<String, Vec<(String, Option<u64>)>>,
    id_map: &HashMap<String, u32>,
    temporal_metadata: &TemporalBindingMetadata,
    extra_metadata_columns: &[String],
    extra_tables: &[TableDefinition],
) -> Result<YamlValue, ControllerError> {
    let mut cleanup_map = serde_yaml::Mapping::new();
    cleanup_map.insert(
        YamlValue::String(KEY_NAME.to_string()),
        YamlValue::String(cleanup_policy.to_string()),
    );

    let mut root = serde_yaml::Mapping::new();
    root.insert(
        YamlValue::String(KEY_CLEANUP_POLICY.to_string()),
        YamlValue::Mapping(cleanup_map),
    );
    root.insert(
        YamlValue::String(KEY_QUERIES.to_string()),
        YamlValue::Sequence(build_sql_queries_yaml(
            cleanup_policy,
            query_keys_map,
            id_map,
            temporal_metadata,
        )),
    );
    root.insert(
        YamlValue::String(KEY_TABLES.to_string()),
        YamlValue::Sequence(build_tables_yaml(
            config,
            extra_metadata_columns,
            extra_tables,
        )),
    );

    Ok(YamlValue::Mapping(root))
}

fn build_sql_queries_yaml(
    cleanup_policy: CleanupPolicy,
    query_keys_map: &IndexMap<String, Vec<(String, Option<u64>)>>,
    id_map: &HashMap<String, u32>,
    temporal_metadata: &TemporalBindingMetadata,
) -> Vec<YamlValue> {
    query_keys_map
        .iter()
        .map(|(query, keys)| {
            let aggregations = keys
                .iter()
                .map(|(key, cleanup_param)| {
                    let mut reference = serde_yaml::Mapping::new();
                    reference.insert(
                        YamlValue::String("aggregation_id".into()),
                        YamlValue::Number(id_map[key].into()),
                    );
                    if let Some((group, level_ms)) = temporal_metadata.get(key) {
                        reference.insert(
                            YamlValue::String("temporal_group".into()),
                            YamlValue::String(group.clone()),
                        );
                        reference.insert(
                            YamlValue::String("temporal_level_ms".into()),
                            YamlValue::Number((*level_ms).into()),
                        );
                    }
                    if let Some(value) = cleanup_param {
                        let field = match cleanup_policy {
                            CleanupPolicy::CircularBuffer => Some("num_aggregates_to_retain"),
                            CleanupPolicy::ReadBased => Some("read_count_threshold"),
                            CleanupPolicy::NoCleanup => None,
                        };
                        if let Some(field) = field {
                            reference.insert(
                                YamlValue::String(field.into()),
                                YamlValue::Number((*value).into()),
                            );
                        }
                    }
                    YamlValue::Mapping(reference)
                })
                .collect();
            let mut entry = serde_yaml::Mapping::new();
            entry.insert(
                YamlValue::String("query".into()),
                YamlValue::String(query.clone()),
            );
            entry.insert(
                YamlValue::String("aggregations".into()),
                YamlValue::Sequence(aggregations),
            );
            YamlValue::Mapping(entry)
        })
        .collect()
}

#[cfg(test)]
mod temporal_materialization_tests {
    use super::*;
    use promql_utilities::data_model::KeyByLabelNames;
    use promql_utilities::query_logics::enums::AggregationType;

    fn state(window_ms: u64) -> IntermediateAggConfig {
        IntermediateAggConfig {
            aggregation_type: AggregationType::SingleSubpopulation,
            aggregation_sub_type: "count".into(),
            window_type: asap_types::enums::WindowType::Tumbling,
            window_size_ms: window_ms,
            slide_interval_ms: window_ms,
            offset_ms: 0,
            spatial_filter: "collector = 'rrc00'".into(),
            metric: "bgp.__event_count__".into(),
            table_name: Some("bgp".into()),
            value_column: Some("__event_count__".into()),
            parameters: HashMap::new(),
            rollup_labels: KeyByLabelNames::empty(),
            grouping_labels: KeyByLabelNames::empty(),
            aggregated_labels: KeyByLabelNames::empty(),
        }
    }

    #[test]
    fn w3_style_unowned_duplicate_helper_is_not_a_requirement() {
        let shared = state(60_000);
        let shared_key = shared.identifying_key();
        let orphan_only = state(300_000);
        let orphan_only_key = orphan_only.identifying_key();
        let mut states = IndexMap::from([
            (shared_key.clone(), shared),
            (orphan_only_key.clone(), orphan_only),
        ]);
        let owned = "SELECT uniqExact(prefix) FROM bgp WHERE operation = 'A'".to_string();
        let orphan = "SELECT uniqExact(prefix) FROM bgp WHERE  operation = 'A'".to_string();
        let mut registrations = IndexMap::from([
            (owned.clone(), vec![(shared_key.clone(), None)]),
            (
                orphan,
                vec![(shared_key.clone(), None), (orphan_only_key.clone(), None)],
            ),
        ]);
        let owners = HashMap::from([(
            owned.clone(),
            std::collections::BTreeMap::from([("q028".into(), vec!["inner".into()])]),
        )]);

        assert_eq!(
            prune_unowned_registrations(&mut registrations, &mut states, &owners),
            1
        );
        assert_eq!(
            registrations.keys().cloned().collect::<Vec<_>>(),
            vec![owned]
        );
        assert!(states.contains_key(&shared_key));
        assert!(!states.contains_key(&orphan_only_key));
    }

    #[test]
    fn explicitly_punted_calendar_query_is_not_validated_as_local() {
        let local_sql = "SELECT count(*) FROM bgp".to_string();
        let weekly_sql =
            "SELECT toStartOfWeek(timestamp), count(*) FROM bgp GROUP BY 1".to_string();
        let mut originals = vec![
            OriginalSqlQuery {
                query_id: "q001_63".into(),
                sql: local_sql.clone(),
            },
            OriginalSqlQuery {
                query_id: "q001_64".into(),
                sql: weekly_sql.clone(),
            },
        ];
        let cadence = |query_id: &str| TemporalCadenceDiagnostic {
            query_id: query_id.into(),
            requested_repetition_ms: 60_000,
            shortest_required_duration_ms: Some(3_600_000),
            effective_repetition_ms: 60_000,
            hierarchical_window: None,
            reason: "test".into(),
        };
        let mut cadences = vec![cadence("q001_63"), cadence("q001_64")];
        let punts = vec![PuntedQuery { query: weekly_sql }];

        let routed = remove_explicit_backend_queries(&mut originals, &mut cadences, &punts);

        assert_eq!(routed, HashSet::from(["q001_64".to_string()]));
        assert_eq!(originals.len(), 1);
        assert_eq!(originals[0].sql, local_sql);
        assert_eq!(cadences.len(), 1);
        assert_eq!(cadences[0].query_id, "q001_63");
    }

    #[test]
    fn one_semantic_state_becomes_tagged_shared_levels() {
        let base = state(60_000);
        let base_key = base.identifying_key();
        let mut states = IndexMap::from([(base_key.clone(), base)]);
        let mut bindings =
            IndexMap::from([("SELECT count(*) FROM bgp".into(), vec![(base_key, None)])]);
        let originals = HashMap::from([(
            "SELECT count(*) FROM bgp".into(),
            std::collections::BTreeMap::from([("q001".into(), vec!["value".into()])]),
        )]);
        let cadence = vec![TemporalCadenceDiagnostic {
            query_id: "q001".into(),
            requested_repetition_ms: 60_000,
            shortest_required_duration_ms: Some(3_600_000),
            effective_repetition_ms: 60_000,
            hierarchical_window: Some(HierarchicalWindowPlan {
                range_ms: 3_600_000,
                cadence_ms: 60_000,
                levels_ms: vec![60_000, 300_000, 3_600_000],
                estimated_worst_case_panes: 5,
                max_panes_per_query: 32,
                feasible: true,
            }),
            reason: "test".into(),
        }];

        let metadata = materialize_temporal_hierarchy(
            &mut states,
            &mut bindings,
            &originals,
            &cadence,
            CleanupPolicy::CircularBuffer,
        );
        assert_eq!(states.len(), 3);
        assert_eq!(bindings.values().next().unwrap().len(), 3);
        assert_eq!(metadata.len(), 3);
        let cleanup_by_level = bindings
            .values()
            .next()
            .unwrap()
            .iter()
            .map(|(key, cleanup)| (states[key].window_size_ms, *cleanup))
            .collect::<HashMap<_, _>>();
        assert_eq!(cleanup_by_level[&60_000], Some(61));
        assert_eq!(cleanup_by_level[&300_000], Some(13));
        assert_eq!(cleanup_by_level[&3_600_000], Some(2));
        let groups = metadata
            .values()
            .map(|(group, _)| group)
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(groups.len(), 1);
    }

    #[test]
    fn recurring_composites_require_exact_subwindow_capability() {
        let recurring = TemporalCadenceDiagnostic {
            query_id: "q".into(),
            requested_repetition_ms: 60_000,
            shortest_required_duration_ms: Some(3_600_000),
            effective_repetition_ms: 60_000,
            hierarchical_window: None,
            reason: "test".into(),
        };
        assert!(recurring_composite_needs_exact_backend(&recurring));

        let aligned = TemporalCadenceDiagnostic {
            effective_repetition_ms: 3_600_000,
            ..recurring
        };
        assert!(!recurring_composite_needs_exact_backend(&aligned));
    }

    #[test]
    fn correlated_terminal_origin_predicate_requires_exact_backend() {
        assert!(correlated_membership_needs_exact_backend(
            "SELECT DISTINCT prefix FROM bgp.bgp_updates WHERE \
             match(as_path, '(^| )7018$')"
        ));
        assert!(!correlated_membership_needs_exact_backend(
            "SELECT DISTINCT prefix FROM bgp.bgp_updates WHERE peer_asn = '7018'"
        ));
    }
}
