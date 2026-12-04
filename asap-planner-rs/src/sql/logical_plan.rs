use indexmap::IndexMap;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};

use asap_types::computed_label::ComputedLabelConfig;
use asap_types::derived_value::DerivedValueConfig;
use asap_types::stateful_transition::StatefulTransitionConfig;

use crate::planner::agg_config::IntermediateAggConfig;
use crate::sql::temporal::TemporalCadenceDiagnostic;
use sql_utilities::ast_matching::pattern_rewrites::{
    build_bucketed_topn_surrogate, build_derived_ratio_surrogates, build_grand_total_pct_surrogate,
    build_group_array_distinct_surrogate, build_group_by_having_count_surrogate,
    build_hidden_countif_having_surrogates, build_lag_gap_surrogate,
    build_lag_transition_surrogate, build_multi_aggregate_surrogates,
    build_running_total_surrogate, build_select_distinct_surrogate,
    build_two_stage_histogram_inner_surrogate, build_weekly_moas_histogram_inner_surrogate,
    hidden_having_alias, parse_bucketed_topn_query, parse_correlated_in_subquery_query,
    parse_derived_ratio_query, parse_grand_total_pct_query, parse_group_array_distinct_query,
    parse_group_by_having_count_query, parse_hidden_countif_having_query, parse_lag_gap_query,
    parse_lag_transition_query, parse_multi_aggregate_query, parse_order_by_and_limit,
    parse_running_total_query, parse_select_distinct_query, parse_two_stage_histogram_query,
    parse_weekly_moas_histogram_query, RatioDenominator, HAVING_COUNT_ALIAS,
};

#[derive(Debug, Clone, Serialize)]
pub struct SqlWorkloadLogicalPlan {
    pub planner: &'static str,
    pub queries: Vec<LogicalQueryPlan>,
    pub original_query_bindings: Vec<OriginalQueryBinding>,
    pub derived_representations: Vec<DerivedObservationPlan>,
    pub maintained_representations: Vec<MaintainedRepresentation>,
    pub sharing: SharingSummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workload_selection: Option<serde_json::Value>,
    pub temporal_cadence: Vec<TemporalCadenceDiagnostic>,
    pub validation: PlanValidationSummary,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PlanValidationSummary {
    pub original_queries: usize,
    pub executable_queries: usize,
    pub missing_requirements: usize,
    pub missing_roles: usize,
    pub incompatible_bindings: usize,
    pub unresolved_serving_configs: usize,
    pub missing_dependencies: usize,
}

#[derive(Debug, Clone)]
pub struct OriginalSqlQuery {
    pub query_id: String,
    pub sql: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct OriginalQueryBinding {
    pub query_id: String,
    pub original_sql: String,
    pub state_inputs: Vec<StateInputBinding>,
    pub ordered_group_join_keys: Vec<String>,
    pub expected_result_schema: Vec<String>,
    pub residual: TypedResidualPlan,
    pub executable: bool,
    pub handler_family: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct StateInputBinding {
    pub semantic_role: String,
    pub hidden: bool,
    pub output_alias: String,
    pub registered_query: String,
    pub aggregation_ids: Vec<u32>,
    pub source_table: Option<String>,
    pub source_filter: String,
    pub ordered_group_keys: Vec<String>,
    pub expected_input_schema: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum TypedResidualPlan {
    ReadStates,
    Join {
        keys: Vec<String>,
    },
    FilterHaving {
        predicates: Vec<TypedPredicate>,
    },
    Project {
        columns: Vec<String>,
    },
    Sort {
        expression: String,
        ascending: bool,
    },
    Limit {
        count: u64,
    },
    Pipeline {
        operators: Vec<TypedResidualPlan>,
    },
    SemiJoin {
        outer_role: String,
        inner_role: String,
        keys: Vec<String>,
        negated: bool,
        windows: Vec<RoleWindow>,
    },
    Arithmetic {
        kind: ArithmeticKind,
        numerator_role: String,
        denominator_role: Option<String>,
        denominator_constant: Option<f64>,
        denominator_floor: Option<f64>,
        multiplier: f64,
        decimals: Option<u32>,
        output_alias: String,
    },
    GroupedHaving {
        visible_role: Option<String>,
        hidden_roles: Vec<String>,
        predicates: Vec<TypedPredicate>,
        projection: Vec<String>,
    },
    Rebucket {
        input_role: String,
        input_group_keys: Vec<String>,
        output_group_keys: Vec<String>,
        output_alias: String,
        having: Vec<TypedPredicate>,
    },
    Cumulative {
        input_role: String,
        order_expression: String,
        ascending: bool,
        output_alias: String,
    },
    PartitionedTopN {
        input_role: String,
        partition_keys: Vec<String>,
        ranking_expression: String,
        descending: bool,
        rank_alias: String,
        limit_per_partition: u64,
    },
    StatefulHistory {
        input_role: String,
        partition_keys: Vec<String>,
        state_column: String,
        predecessor_alias: Option<String>,
        predicate: Option<String>,
        history_window: RoleWindow,
        output_window: RoleWindow,
        output_alias: String,
    },
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ArithmeticKind {
    Divide,
    PercentOfTotal,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RoleWindow {
    pub role: String,
    pub start: String,
    pub end: String,
}

#[derive(Debug, Clone)]
struct HandlerRequirement {
    role: String,
    surrogate: String,
    hidden: bool,
}

#[derive(Debug, Clone)]
struct HandlerLoweringDescriptor {
    family: &'static str,
    requirements: Vec<HandlerRequirement>,
    join_keys: Vec<String>,
    result_schema: Vec<String>,
    residual: TypedResidualPlan,
}

#[derive(Debug, Clone, Serialize)]
pub struct TypedPredicate {
    pub expression: String,
    pub comparison: String,
    pub threshold: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DerivedObservationPlan {
    pub name: String,
    pub operator: String,
    pub source_columns: Vec<String>,
    pub output_schema: String,
    pub fanout: bool,
    pub stateful: bool,
    pub representation_policy: RepresentationPolicyPlan,
    pub consumer_aggregation_ids: Vec<u32>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RepresentationMechanism {
    TransientDerivedObservation,
    PersistableDerivedObservation,
    ExactMaintainedSummary,
    ApproximateMaintainedSketch,
    ExactFallback,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetentionPolicyPlan {
    TransientOnly,
    DerivedJournalWhenEnabled,
    SummaryCheckpoint,
    DerivedJournalAndSummaryCheckpointWhenEnabled,
    NoMaintainedRepresentation,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RepresentationPolicyPlan {
    pub mechanism: RepresentationMechanism,
    pub retention: RetentionPolicyPlan,
    pub policy: &'static str,
}

#[derive(Debug, Clone, Serialize)]
pub struct LogicalQueryPlan {
    /// The SQL text registered in inference_config.yaml. For simple queries this
    /// is the original query. For decomposed query families this is the
    /// canonical surrogate Q' that the runtime binds to maintained state.
    pub registered_query: String,
    pub requirements: Vec<QueryRequirementPlan>,
    pub residual: ResidualPlan,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueryRequirementPlan {
    pub aggregation_id: u32,
    pub deduplication_key: String,
    pub source_table: Option<String>,
    pub metric: String,
    pub value_column: Option<String>,
    pub source_filter: String,
    pub grouping_labels: Vec<String>,
    pub aggregated_labels: Vec<String>,
    pub rollup_labels: Vec<String>,
    pub statistic: String,
    pub representation: String,
    pub representation_policy: RepresentationPolicyPlan,
    pub window: WindowPlan,
    pub sketch_parameters: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct WindowPlan {
    pub window_type: String,
    pub window_size_ms: u64,
    pub slide_interval_ms: u64,
    pub offset_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ResidualPlan {
    /// Residual work is currently inferred from the canonical query text. The
    /// engine still has specialized handlers for several cases, but this list
    /// makes the query-time work visible in one place.
    pub operators: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MaintainedRepresentation {
    pub aggregation_id: u32,
    pub deduplication_key: String,
    pub source_table: Option<String>,
    pub metric: String,
    pub value_column: Option<String>,
    pub source_filter: String,
    pub grouping_labels: Vec<String>,
    pub statistic: String,
    pub representation: String,
    pub representation_policy: RepresentationPolicyPlan,
    pub window: WindowPlan,
    pub consumer_queries: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SharingSummary {
    pub registered_query_count: usize,
    pub maintained_representation_count: usize,
    pub shared_representation_count: usize,
}

pub fn build_sql_workload_logical_plan(
    dedup_map: &IndexMap<String, IntermediateAggConfig>,
    query_keys_map: &IndexMap<String, Vec<(String, Option<u64>)>>,
    id_map: &HashMap<String, u32>,
    computed_label_cols: &IndexMap<String, ComputedLabelConfig>,
    stateful_transitions: &IndexMap<String, StatefulTransitionConfig>,
    derived_value_cols: &IndexMap<String, DerivedValueConfig>,
    original_queries: &[OriginalSqlQuery],
    workload_selection: Option<serde_json::Value>,
) -> SqlWorkloadLogicalPlan {
    let queries = query_keys_map
        .iter()
        .map(|(registered_query, keys)| {
            let requirements = keys
                .iter()
                .filter_map(|(key, _cleanup)| {
                    let cfg = dedup_map.get(key)?;
                    let aggregation_id = *id_map.get(key)?;
                    Some(requirement_from_config(aggregation_id, key, cfg))
                })
                .collect();
            LogicalQueryPlan {
                registered_query: registered_query.clone(),
                requirements,
                residual: infer_residual_plan(registered_query),
            }
        })
        .collect();

    let mut consumers_by_key: HashMap<&str, Vec<String>> = HashMap::new();
    for (registered_query, keys) in query_keys_map {
        for (key, _cleanup) in keys {
            consumers_by_key
                .entry(key.as_str())
                .or_default()
                .push(registered_query.clone());
        }
    }

    let derived_representations = build_derived_observation_plans(
        dedup_map,
        id_map,
        computed_label_cols,
        stateful_transitions,
        derived_value_cols,
    );

    let maintained_representations = dedup_map
        .iter()
        .filter_map(|(key, cfg)| {
            let aggregation_id = *id_map.get(key)?;
            let mut consumers = consumers_by_key.remove(key.as_str()).unwrap_or_default();
            consumers.sort();
            consumers.dedup();
            Some(MaintainedRepresentation {
                aggregation_id,
                deduplication_key: key.clone(),
                source_table: cfg.table_name.clone(),
                metric: cfg.metric.clone(),
                value_column: cfg.value_column.clone(),
                source_filter: cfg.spatial_filter.clone(),
                grouping_labels: sorted_labels(&cfg.grouping_labels.labels),
                statistic: cfg.aggregation_sub_type.clone(),
                representation: cfg.aggregation_type.to_string(),
                representation_policy: maintained_policy(cfg),
                window: window_from_config(cfg),
                consumer_queries: consumers,
            })
        })
        .collect::<Vec<_>>();

    let shared_representation_count = maintained_representations
        .iter()
        .filter(|r| r.consumer_queries.len() > 1)
        .count();

    let original_query_bindings =
        build_original_query_bindings(original_queries, dedup_map, query_keys_map, id_map);

    SqlWorkloadLogicalPlan {
        planner: "bgpsketch-rule-based-ir-v1",
        queries,
        original_query_bindings,
        derived_representations,
        sharing: SharingSummary {
            registered_query_count: query_keys_map.len(),
            maintained_representation_count: dedup_map.len(),
            shared_representation_count,
        },
        maintained_representations,
        workload_selection,
        temporal_cadence: Vec::new(),
        validation: PlanValidationSummary::default(),
    }
}

/// Fail closed when the exported typed binding cannot be resolved to the
/// selected physical states with a compatible grouping schema.
pub fn validate_selected_workload_plan(
    plan: &SqlWorkloadLogicalPlan,
    states: &IndexMap<String, IntermediateAggConfig>,
    bindings: &IndexMap<String, Vec<(String, Option<u64>)>>,
    id_map: &HashMap<String, u32>,
) -> Result<PlanValidationSummary, String> {
    let by_id: HashMap<u32, (&str, &IntermediateAggConfig)> = states
        .iter()
        .filter_map(|(key, cfg)| id_map.get(key).map(|id| (*id, (key.as_str(), cfg))))
        .collect();
    let mut summary = PlanValidationSummary {
        original_queries: plan.original_query_bindings.len(),
        ..Default::default()
    };
    let mut errors = Vec::new();

    for binding in &plan.original_query_bindings {
        let mut valid = true;
        if binding.state_inputs.is_empty() {
            summary.missing_requirements += 1;
            errors.push(format!(
                "{} has no maintained-state requirements",
                binding.query_id
            ));
            valid = false;
        }
        if !binding.executable {
            summary.missing_roles += 1;
            errors.push(format!(
                "{} is missing one or more semantic roles",
                binding.query_id
            ));
            valid = false;
        }
        for input in &binding.state_inputs {
            if input.aggregation_ids.is_empty() {
                summary.missing_roles += 1;
                errors.push(format!(
                    "{} role {} has no selected state",
                    binding.query_id, input.semantic_role
                ));
                valid = false;
                continue;
            }
            if !bindings.contains_key(&input.registered_query) {
                summary.unresolved_serving_configs += 1;
                errors.push(format!(
                    "{} role {} has unresolved serving query",
                    binding.query_id, input.semantic_role
                ));
                valid = false;
            }
            for aggregation_id in &input.aggregation_ids {
                let Some((_, cfg)) = by_id.get(aggregation_id).copied() else {
                    summary.missing_requirements += 1;
                    errors.push(format!(
                        "{} role {} references absent state {}",
                        binding.query_id, input.semantic_role, aggregation_id
                    ));
                    valid = false;
                    continue;
                };
                let physical_keys: std::collections::HashSet<&str> = cfg
                    .aggregated_labels
                    .labels
                    .iter()
                    .chain(cfg.grouping_labels.labels.iter())
                    .chain(cfg.rollup_labels.labels.iter())
                    .map(String::as_str)
                    .collect();
                let missing: Vec<&str> = input
                    .ordered_group_keys
                    .iter()
                    .map(String::as_str)
                    .filter(|key| !is_temporal_output_key(key) && !physical_keys.contains(key))
                    .collect();
                if !missing.is_empty() {
                    summary.incompatible_bindings += 1;
                    errors.push(format!(
                        "{} role {} expects group keys {:?}, but state {} provides {:?}",
                        binding.query_id,
                        input.semantic_role,
                        missing,
                        aggregation_id,
                        physical_keys
                    ));
                    valid = false;
                }
            }
        }
        if valid {
            summary.executable_queries += 1;
        }
    }
    if errors.is_empty() {
        Ok(summary)
    } else {
        Err(format!(
            "workload plan validation failed ({} executable of {}): {}",
            summary.executable_queries,
            summary.original_queries,
            errors.join("; ")
        ))
    }
}

fn output_alias(expr: &str) -> String {
    let expr = expr.trim().trim_end_matches(';').trim();
    let lower = expr.to_lowercase();
    lower
        .rfind(" as ")
        .map(|i| expr[i + 4..].trim().trim_matches('`').to_string())
        .unwrap_or_else(|| expr.trim().to_string())
}

/// Return the outer SELECT-list expressions without depending on whether
/// `FROM` is separated by spaces or newlines. Commas inside function calls,
/// tuples, and quoted literals do not split the list.
fn outer_select_items(sql: &str) -> Vec<&str> {
    fn keyword_at(sql: &str, offset: usize, keyword: &str) -> bool {
        let bytes = sql.as_bytes();
        let end = offset + keyword.len();
        if end > bytes.len() || !sql[offset..end].eq_ignore_ascii_case(keyword) {
            return false;
        }
        let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
        (offset == 0 || !is_ident(bytes[offset - 1]))
            && (end == bytes.len() || !is_ident(bytes[end]))
    }

    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut select_start = None;
    let mut from_start = None;
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if q == b'\'' && i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => quote = Some(b),
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 && select_start.is_none() && keyword_at(sql, i, "select") => {
                select_start = Some(i + "select".len());
                i += "select".len();
                continue;
            }
            _ if depth == 0 && select_start.is_some() && keyword_at(sql, i, "from") => {
                from_start = Some(i);
                break;
            }
            _ => {}
        }
        i += 1;
    }
    let Some(start) = select_start else {
        return Vec::new();
    };
    let end = from_start.unwrap_or(sql.len());
    let select = &sql[start..end];
    let mut items = Vec::new();
    let mut item_start = 0usize;
    depth = 0;
    quote = None;
    let bytes = select.as_bytes();
    i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if q == b'\'' && i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
        } else {
            match b {
                b'\'' | b'"' | b'`' => quote = Some(b),
                b'(' => depth += 1,
                b')' => depth = depth.saturating_sub(1),
                b',' if depth == 0 => {
                    items.push(select[item_start..i].trim());
                    item_start = i + 1;
                }
                _ => {}
            }
        }
        i += 1;
    }
    items.push(select[item_start..].trim());
    items.into_iter().filter(|item| !item.is_empty()).collect()
}

fn group_clause(sql: &str) -> Option<String> {
    let lower = sql
        .to_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let start = lower.find(" group by ")? + " group by ".len();
    let tail = &lower[start..];
    let end = [" having ", " order by ", " limit "]
        .iter()
        .filter_map(|marker| tail.find(marker))
        .min()
        .unwrap_or(tail.len());
    Some(
        tail[..end]
            .trim()
            .trim_end_matches(';')
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" "),
    )
}

fn where_clause(sql: &str) -> Option<String> {
    let lower = sql
        .to_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let start = lower.find(" where ")? + " where ".len();
    let tail = &lower[start..];
    let end = [" group by ", " having ", " order by ", " limit "]
        .iter()
        .filter_map(|marker| tail.find(marker))
        .min()
        .unwrap_or(tail.len());
    Some(
        tail[..end]
            .trim()
            .trim_end_matches(';')
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" "),
    )
}

fn select_output_alias(sql: &str) -> String {
    outer_select_items(sql)
        .into_iter()
        .last()
        .map(output_alias)
        .unwrap_or_else(|| "result".into())
}

fn select_aliases(sql: &str) -> Vec<String> {
    outer_select_items(sql)
        .into_iter()
        .map(output_alias)
        .map(|x| x.to_lowercase())
        .collect()
}

/// Visible aggregate output aliases of a direct query, in SELECT order.
///
/// Some native SQL handlers register a bundle of physical states for one
/// direct query (for example count + countIf + uniqExact).  The generic
/// descriptor intentionally remains one requirement, but the exported typed
/// binding must retain the semantic identity of every state in that bundle.
fn direct_aggregate_output_aliases(sql: &str) -> Vec<String> {
    const AGGREGATES: &[&str] = &[
        "count(",
        "countif(",
        "sum(",
        "sumif(",
        "min(",
        "max(",
        "avg(",
        "uniq(",
        "uniqexact(",
        "grouparray(",
        "argmax(",
        "argmin(",
        "quantile(",
        "quantileexact(",
    ];
    outer_select_items(sql)
        .into_iter()
        .filter(|item| {
            let normalized: String = item
                .chars()
                .filter(|c| !c.is_ascii_whitespace())
                .flat_map(char::to_lowercase)
                .collect();
            AGGREGATES.iter().any(|agg| normalized.starts_with(agg))
        })
        .map(output_alias)
        .map(|alias| alias.to_ascii_lowercase())
        .collect()
}

fn requirement(role: impl Into<String>, surrogate: String, hidden: bool) -> HandlerRequirement {
    HandlerRequirement {
        role: role.into(),
        surrogate,
        hidden,
    }
}

fn timestamp_bound(sql: &str, op: &str) -> String {
    let lower = sql.to_lowercase();
    let needle = format!("timestamp {op}");
    lower
        .find(&needle)
        .and_then(|i| {
            let tail = &sql[i + needle.len()..];
            let begin = tail.find('\'')? + 1;
            let end = tail[begin..].find('\'')? + begin;
            Some(tail[begin..end].to_string())
        })
        .unwrap_or_default()
}

fn role_window(role: &str, sql: &str) -> RoleWindow {
    RoleWindow {
        role: role.into(),
        start: timestamp_bound(sql, ">="),
        end: timestamp_bound(sql, "<"),
    }
}

/// Converts the metadata already recovered by each specialized SQL handler
/// into the common workload-planning contract. The surrogate SQL is only the
/// stable identity of a logical requirement; composition semantics live in
/// the typed residual variants below and never depend on requirement order.
fn lower_handler_descriptor(original: &OriginalSqlQuery) -> HandlerLoweringDescriptor {
    // Handler parsers accept a SQL statement, not a statement delimiter.
    // Normalize it once here so descriptor lowering and the runtime-facing
    // surrogate builders see the same text regardless of whether workload
    // files include a trailing semicolon.
    let normalized_sql = original
        .sql
        .trim()
        .trim_end_matches(';')
        .trim_end()
        .to_string();
    let sql = &normalized_sql;

    if let Some(m) = parse_select_distinct_query(sql) {
        return HandlerLoweringDescriptor {
            family: "select_distinct",
            requirements: vec![requirement(
                "__distinct_count__",
                build_select_distinct_surrogate(&m),
                false,
            )],
            join_keys: Vec::new(),
            result_schema: vec![m.column],
            residual: TypedResidualPlan::ReadStates,
        };
    }

    if let Some(m) = parse_correlated_in_subquery_query(sql) {
        let outer = requirement("outer", m.outer_query.clone(), false);
        let inner = requirement("inner", m.inner_query.clone(), false);
        return HandlerLoweringDescriptor {
            family: "correlated_set_membership",
            requirements: vec![outer, inner],
            join_keys: vec![m.join_col.clone()],
            result_schema: select_aliases(sql),
            residual: TypedResidualPlan::SemiJoin {
                outer_role: "outer".into(),
                inner_role: "inner".into(),
                keys: vec![m.join_col],
                negated: m.negated,
                windows: vec![
                    role_window("outer", &m.outer_query),
                    role_window("inner", &m.inner_query),
                ],
            },
        };
    }
    if let Some(m) = parse_hidden_countif_having_query(sql) {
        let surrogates = build_hidden_countif_having_surrogates(&m);
        let mut requirements = vec![requirement(m.alias.clone(), surrogates[0].clone(), false)];
        let mut hidden_roles = Vec::new();
        let mut predicates = Vec::new();
        for (i, ((condition, comparison, threshold), surrogate)) in
            m.hidden.iter().zip(surrogates.iter().skip(1)).enumerate()
        {
            let role = hidden_having_alias(i);
            hidden_roles.push(role.clone());
            requirements.push(requirement(role.clone(), surrogate.clone(), true));
            predicates.push(TypedPredicate {
                expression: format!("{role}:{condition}"),
                comparison: comparison.clone(),
                threshold: *threshold,
            });
        }
        return HandlerLoweringDescriptor {
            family: "hidden_countif_having",
            requirements,
            join_keys: vec![m.group_col.clone()],
            result_schema: vec![m.group_col.clone(), m.alias.clone()],
            residual: TypedResidualPlan::GroupedHaving {
                visible_role: Some(m.alias),
                hidden_roles,
                predicates,
                projection: select_aliases(sql),
            },
        };
    }
    if let Some(m) = parse_grand_total_pct_query(sql) {
        let surrogate = build_grand_total_pct_surrogate(&m);
        return HandlerLoweringDescriptor {
            family: "grand_total_percentage",
            requirements: vec![requirement(m.agg_alias.clone(), surrogate, false)],
            join_keys: m.group_by_cols.clone(),
            result_schema: m
                .group_by_cols
                .iter()
                .cloned()
                .chain([m.agg_alias.clone(), m.pct_alias.clone()])
                .collect(),
            residual: TypedResidualPlan::Arithmetic {
                kind: ArithmeticKind::PercentOfTotal,
                numerator_role: m.agg_alias.clone(),
                denominator_role: None,
                denominator_constant: None,
                denominator_floor: None,
                multiplier: m.multiplier,
                decimals: Some(m.decimals),
                output_alias: m.pct_alias,
            },
        };
    }
    if let Some(m) = parse_derived_ratio_query(sql) {
        let surrogates = build_derived_ratio_surrogates(&m);
        let numerator_role = m
            .numerator
            .exposed_alias
            .clone()
            .unwrap_or_else(|| "__ratio_numerator__".into());
        let (denominator_role, denominator_constant, denominator_floor) = match &m.denominator {
            RatioDenominator::Aggregate { component, floor } => (
                Some(
                    component
                        .exposed_alias
                        .clone()
                        .unwrap_or_else(|| "__ratio_denominator__".into()),
                ),
                None,
                *floor,
            ),
            RatioDenominator::Constant(value) => (None, Some(*value), None),
        };
        let mut requirements = vec![requirement(
            numerator_role.clone(),
            surrogates[0].clone(),
            false,
        )];
        if let (Some(role), Some(surrogate)) = (denominator_role.clone(), surrogates.get(1)) {
            requirements.push(requirement(role, surrogate.clone(), false));
        }
        return HandlerLoweringDescriptor {
            family: "derived_ratio",
            requirements,
            join_keys: m.group_by_cols.clone(),
            result_schema: select_aliases(sql),
            residual: TypedResidualPlan::Arithmetic {
                kind: ArithmeticKind::Divide,
                numerator_role,
                denominator_role,
                denominator_constant,
                denominator_floor,
                multiplier: m.multiplier,
                decimals: m.decimals,
                output_alias: m.ratio_alias,
            },
        };
    }
    if let Some(m) = parse_group_by_having_count_query(sql) {
        return HandlerLoweringDescriptor {
            family: "grouped_count_having",
            requirements: vec![requirement(
                HAVING_COUNT_ALIAS,
                build_group_by_having_count_surrogate(&m),
                true,
            )],
            join_keys: m.columns.clone(),
            result_schema: m.columns.clone(),
            residual: TypedResidualPlan::GroupedHaving {
                visible_role: None,
                hidden_roles: vec![HAVING_COUNT_ALIAS.into()],
                predicates: vec![TypedPredicate {
                    expression: HAVING_COUNT_ALIAS.into(),
                    comparison: m.having_op_text,
                    threshold: m.having_value as f64,
                }],
                projection: m.columns,
            },
        };
    }
    if let Some(m) = parse_two_stage_histogram_query(sql) {
        return HandlerLoweringDescriptor {
            family: "two_stage_histogram",
            requirements: vec![requirement(
                m.inner_alias.clone(),
                build_two_stage_histogram_inner_surrogate(&m),
                false,
            )],
            join_keys: vec![m.inner_group_col.clone()],
            result_schema: vec![m.outer_group_col.clone(), m.outer_alias.clone()],
            residual: TypedResidualPlan::Rebucket {
                input_role: m.inner_alias,
                input_group_keys: vec![m.inner_group_col],
                output_group_keys: vec![m.outer_group_col],
                output_alias: m.outer_alias,
                having: Vec::new(),
            },
        };
    }
    if let Some(m) = parse_weekly_moas_histogram_query(sql) {
        return HandlerLoweringDescriptor {
            family: "weekly_moas_histogram",
            requirements: vec![requirement(
                m.cnt_alias.clone(),
                build_weekly_moas_histogram_inner_surrogate(&m),
                false,
            )],
            join_keys: vec![m.week_col.clone(), m.prefix_col.clone()],
            result_schema: vec![m.week_col.clone(), m.outer_alias.clone()],
            residual: TypedResidualPlan::Rebucket {
                input_role: m.cnt_alias.clone(),
                input_group_keys: vec![m.week_col.clone(), m.prefix_col],
                output_group_keys: vec![m.week_col],
                output_alias: m.outer_alias,
                having: vec![TypedPredicate {
                    expression: m.cnt_alias,
                    comparison: m.having_op,
                    threshold: m.having_threshold,
                }],
            },
        };
    }
    if let Some(m) = parse_bucketed_topn_query(sql) {
        return HandlerLoweringDescriptor {
            family: "bucketed_topn",
            requirements: vec![requirement(
                m.cnt_alias.clone(),
                build_bucketed_topn_surrogate(&m),
                false,
            )],
            join_keys: vec![m.bucket_alias.clone(), m.key_col.clone()],
            result_schema: vec![
                m.bucket_alias.clone(),
                m.key_col.clone(),
                m.cnt_alias.clone(),
                m.rnk_alias.clone(),
            ],
            residual: TypedResidualPlan::PartitionedTopN {
                input_role: m.cnt_alias.clone(),
                partition_keys: vec![m.bucket_alias],
                ranking_expression: m.cnt_alias,
                descending: m.descending,
                rank_alias: m.rnk_alias,
                limit_per_partition: m.n,
            },
        };
    }
    if let Some(m) = parse_running_total_query(sql) {
        return HandlerLoweringDescriptor {
            family: "running_total",
            requirements: vec![requirement(
                m.agg_alias.clone(),
                build_running_total_surrogate(&m),
                false,
            )],
            join_keys: m.group_by_cols.clone(),
            result_schema: m
                .group_by_cols
                .iter()
                .cloned()
                .chain([m.agg_alias.clone(), m.running_alias.clone()])
                .collect(),
            residual: TypedResidualPlan::Cumulative {
                input_role: m.agg_alias,
                order_expression: m.window_order_col,
                ascending: m.window_order_ascending,
                output_alias: m.running_alias,
            },
        };
    }
    if let Some(m) = parse_lag_gap_query(sql) {
        return HandlerLoweringDescriptor {
            family: "lag_gap",
            requirements: vec![requirement(
                m.outer_agg_alias.clone(),
                build_lag_gap_surrogate(&m),
                false,
            )],
            join_keys: vec![m.partition_col.clone()],
            result_schema: vec![m.partition_col.clone(), m.outer_agg_alias.clone()],
            residual: TypedResidualPlan::StatefulHistory {
                input_role: m.outer_agg_alias.clone(),
                partition_keys: vec![m.partition_col],
                state_column: m.state_column,
                predecessor_alias: Some(m.gap_alias),
                predicate: m.min_gap.map(|x| format!("gap > {x}")),
                history_window: RoleWindow {
                    role: "history".into(),
                    start: String::new(),
                    end: m.end.clone(),
                },
                output_window: RoleWindow {
                    role: "output".into(),
                    start: m.start,
                    end: m.end,
                },
                output_alias: m.outer_agg_alias,
            },
        };
    }
    if let Some(m) = parse_lag_transition_query(sql) {
        return HandlerLoweringDescriptor {
            family: "lag_transition",
            requirements: vec![requirement(
                m.alias.clone(),
                build_lag_transition_surrogate(&m),
                false,
            )],
            join_keys: vec![m.group_label.clone()],
            result_schema: vec![m.group_label.clone(), m.alias.clone()],
            residual: TypedResidualPlan::StatefulHistory {
                input_role: m.alias.clone(),
                partition_keys: m.partition_by,
                state_column: m.state_column,
                predecessor_alias: Some(m.previous_alias),
                predicate: Some(m.predicate),
                history_window: RoleWindow {
                    role: "history".into(),
                    start: m.start.clone(),
                    end: m.end.clone(),
                },
                output_window: RoleWindow {
                    role: "output".into(),
                    start: m.start,
                    end: m.end,
                },
                output_alias: m.alias,
            },
        };
    }
    if let Some(m) = parse_multi_aggregate_query(sql) {
        let requirements = build_multi_aggregate_surrogates(&m)
            .into_iter()
            .zip(m.aggregate_exprs.iter().map(|expr| output_alias(expr)))
            .map(|(surrogate, role)| {
                // groupArray(DISTINCT ...) is registered as an exact
                // SetAggregator through its canonical uniqExact surrogate.
                // Preserve the visible role while matching that physical
                // registration exactly; otherwise the broad component
                // matcher can bind it to its sibling cardinality state.
                let surrogate = parse_group_array_distinct_query(&surrogate)
                    .map(|m| build_group_array_distinct_surrogate(&m))
                    .unwrap_or(surrogate);
                requirement(role, surrogate, false)
            })
            .collect();
        let join_keys: Vec<String> = m.group_by_cols.iter().map(|x| output_alias(x)).collect();
        let mut schema = join_keys.clone();
        schema.extend(m.aggregate_exprs.iter().map(|x| output_alias(x)));
        let mut operators = vec![TypedResidualPlan::Join {
            keys: join_keys.clone(),
        }];
        if !m.having.is_empty() {
            operators.push(TypedResidualPlan::FilterHaving {
                predicates: m
                    .having
                    .iter()
                    .map(|(e, c, t)| TypedPredicate {
                        expression: e.clone(),
                        comparison: c.clone(),
                        threshold: *t,
                    })
                    .collect(),
            });
        }
        operators.push(TypedResidualPlan::Project {
            columns: schema.clone(),
        });
        let (order, limit) = parse_order_by_and_limit(&m.order_by_and_limit);
        operators.extend(order.into_iter().map(|item| TypedResidualPlan::Sort {
            expression: item.column,
            ascending: item.ascending,
        }));
        if let Some(count) = limit {
            operators.push(TypedResidualPlan::Limit { count });
        }
        return HandlerLoweringDescriptor {
            family: "multi_aggregate",
            requirements,
            join_keys,
            result_schema: schema,
            residual: TypedResidualPlan::Pipeline { operators },
        };
    }

    let role = select_output_alias(sql);
    HandlerLoweringDescriptor {
        family: "direct",
        requirements: vec![requirement(role, sql.clone(), false)],
        join_keys: Vec::new(),
        // A direct maintained-state read still reconstructs its visible
        // group/derived keys and aggregate alias.  Leaving this empty made
        // the typed feasibility layer treat valid derived/group columns as
        // if they could not be produced by the state read.
        result_schema: select_aliases(sql),
        residual: TypedResidualPlan::ReadStates,
    }
}

fn registered_matches_component(registered: &str, surrogate: &str, alias: &str) -> bool {
    let registered = registered.to_lowercase();
    let surrogate = surrogate.to_lowercase();
    if !select_aliases(&registered)
        .iter()
        .any(|candidate| candidate == &alias.to_lowercase())
    {
        return false;
    }
    if where_clause(&surrogate) != where_clause(&registered) {
        return false;
    }
    if group_clause(&surrogate) != group_clause(&registered) {
        return false;
    }
    true
}

fn registered_matches_specialized_component(registered: &str, surrogate: &str) -> bool {
    where_clause(surrogate) == where_clause(registered)
        && group_clause(surrogate) == group_clause(registered)
}

pub fn build_original_query_registration_map(
    originals: &[OriginalSqlQuery],
    bindings: &IndexMap<String, Vec<(String, Option<u64>)>>,
    states: &IndexMap<String, IntermediateAggConfig>,
) -> HashMap<String, BTreeMap<String, Vec<String>>> {
    let mut out: HashMap<String, BTreeMap<String, Vec<String>>> = HashMap::new();
    for original in originals {
        let descriptor = lower_handler_descriptor(original);
        let specialized = descriptor.family != "direct";
        for component in descriptor.requirements {
            let surrogate = component.surrogate;
            let role = component.role;
            let registered_alias = select_output_alias(&surrogate);
            // Preserve exact original-query identity whenever that exact
            // registration exists.  Component matching is intentionally a
            // fallback only for a composed query's generated surrogates; it
            // is too weak to associate unrelated single-aggregate queries
            // that happen to share an alias and GROUP BY (q019/q045 and
            // q044/q047 were previously conflated this way).
            let matched = bindings
                .get_key_value(&surrogate)
                .filter(|(_, keys)| {
                    registration_supports_requirement(
                        keys,
                        states,
                        &descriptor.join_keys,
                        &surrogate,
                    )
                })
                .or_else(|| bindings.get_key_value(&original.sql))
                .filter(|(_, keys)| {
                    registration_supports_requirement(
                        keys,
                        states,
                        &descriptor.join_keys,
                        &surrogate,
                    )
                })
                .or_else(|| {
                    bindings.iter().find(|(registered, keys)| {
                        registered_matches_component(registered, &surrogate, &registered_alias)
                            && registration_supports_requirement(
                                keys,
                                states,
                                &descriptor.join_keys,
                                &surrogate,
                            )
                    })
                })
                .or_else(|| {
                    specialized.then(|| {
                        bindings.iter().find(|(registered, keys)| {
                            registered_matches_specialized_component(registered, &surrogate)
                                && registration_supports_requirement(
                                    keys,
                                    states,
                                    &descriptor.join_keys,
                                    &surrogate,
                                )
                        })
                    })?
                });
            if let Some((registered, _)) = matched {
                let roles = out
                    .entry(registered.clone())
                    .or_default()
                    .entry(original.query_id.clone())
                    .or_default();
                if !roles.contains(&role) {
                    roles.push(role);
                }
            }
        }
    }
    out
}

fn registration_supports_requirement(
    keys: &Vec<(String, Option<u64>)>,
    states: &IndexMap<String, IntermediateAggConfig>,
    expected_group_keys: &[String],
    surrogate: &str,
) -> bool {
    let required_duration = crate::sql::temporal::explicit_population_durations_ms(surrogate)
        .into_iter()
        .min();
    expected_group_keys.iter().all(|expected| {
        is_temporal_output_key(expected)
            || keys.iter().any(|(key, _)| {
                states.get(key).is_some_and(|cfg| {
                    cfg.aggregated_labels.labels.contains(expected)
                        || cfg.grouping_labels.labels.contains(expected)
                        || cfg.rollup_labels.labels.contains(expected)
                })
            })
    }) && required_duration.is_none_or(|duration| {
        keys.iter().all(|(key, _)| {
            states.get(key).is_some_and(|cfg| {
                cfg.window_size_ms <= duration && duration % cfg.window_size_ms == 0
            })
        })
    })
}

pub fn validate_original_query_registration_map(
    originals: &[OriginalSqlQuery],
    registration_map: &HashMap<String, BTreeMap<String, Vec<String>>>,
) -> Result<(), String> {
    for original in originals {
        let descriptor = lower_handler_descriptor(original);
        let expected: BTreeMap<String, usize> = descriptor
            .requirements
            .iter()
            .map(|requirement| requirement.role.clone())
            .fold(BTreeMap::new(), |mut counts, role| {
                *counts.entry(role).or_insert(0) += 1;
                counts
            });
        let actual: BTreeMap<String, usize> = registration_map
            .values()
            .filter_map(|queries| queries.get(&original.query_id))
            .flatten()
            .cloned()
            .fold(BTreeMap::new(), |mut counts, role| {
                *counts.entry(role).or_insert(0) += 1;
                counts
            });
        if actual != expected {
            return Err(format!(
                "original query {} has no executable maintained-state bundle: expected roles {:?}, recovered {:?}; registrations {:?}",
                original.query_id,
                expected,
                actual,
                registration_map.keys().collect::<Vec<_>>()
            ));
        }
    }
    Ok(())
}

fn build_original_query_bindings(
    originals: &[OriginalSqlQuery],
    states: &IndexMap<String, IntermediateAggConfig>,
    bindings: &IndexMap<String, Vec<(String, Option<u64>)>>,
    id_map: &HashMap<String, u32>,
) -> Vec<OriginalQueryBinding> {
    let supports_descriptor_keys = |keys: &Vec<(String, Option<u64>)>, expected: &[String]| {
        expected.iter().all(|expected_key| {
            is_temporal_output_key(expected_key)
                || keys.iter().any(|(key, _)| {
                    states.get(key).is_some_and(|cfg| {
                        cfg.aggregated_labels.labels.contains(expected_key)
                            || cfg.grouping_labels.labels.contains(expected_key)
                            || cfg.rollup_labels.labels.contains(expected_key)
                    })
                })
        })
    };
    originals
        .iter()
        .map(|original| {
            let descriptor = lower_handler_descriptor(original);
            let specialized = descriptor.family != "direct";
            let mut state_inputs = Vec::new();
            let direct_state_roles = direct_aggregate_output_aliases(&original.sql);
            let mut split_direct_state_bundle = false;
            for component in &descriptor.requirements {
                let surrogate = &component.surrogate;
                let role = &component.role;
                let registered_alias = select_output_alias(surrogate);
                let matched = bindings
                    .get_key_value(surrogate)
                    .filter(|(_, keys)| supports_descriptor_keys(keys, &descriptor.join_keys))
                    .or_else(|| bindings.get_key_value(&original.sql))
                    .filter(|(_, keys)| supports_descriptor_keys(keys, &descriptor.join_keys))
                    .or_else(|| {
                        bindings.iter().find(|(registered, _)| {
                            registered_matches_component(registered, surrogate, &registered_alias)
                        })
                    })
                    .filter(|(_, keys)| supports_descriptor_keys(keys, &descriptor.join_keys))
                    .or_else(|| {
                        specialized.then(|| {
                            bindings.iter().find(|(registered, keys)| {
                                registered_matches_specialized_component(registered, surrogate)
                                    && supports_descriptor_keys(keys, &descriptor.join_keys)
                            })
                        })?
                    });
                let Some((registered, keys)) = matched else {
                    continue;
                };
                let aggregation_ids: Vec<u32> = keys
                    .iter()
                    .filter_map(|(key, _)| id_map.get(key).copied())
                    .collect();

                // Native direct-query planners register one physical
                // state per visible output. Its query registration stores the
                // states as one bundle, while the direct logical descriptor
                // historically assigned that bundle only the final alias.
                // Export one typed input per physical state so downstream
                // consumers retain the original semantic identity of every
                // aggregate branch (including mixed count/countIf/uniqExact).
                if descriptor.family == "direct"
                    && descriptor.requirements.len() == 1
                    && direct_state_roles.len() > 1
                    && direct_state_roles.len() == keys.len()
                {
                    for ((key, _), role) in keys.iter().zip(&direct_state_roles) {
                        let Some(cfg) = states.get(key) else {
                            continue;
                        };
                        let Some(aggregation_id) = id_map.get(key).copied() else {
                            continue;
                        };
                        state_inputs.push(StateInputBinding {
                            semantic_role: role.clone(),
                            hidden: false,
                            output_alias: role.clone(),
                            registered_query: registered.clone(),
                            aggregation_ids: vec![aggregation_id],
                            source_table: cfg.table_name.clone(),
                            source_filter: cfg.spatial_filter.clone(),
                            ordered_group_keys: Vec::new(),
                            expected_input_schema: vec![role.clone()],
                        });
                    }
                    split_direct_state_bundle = true;
                    continue;
                }
                let Some(cfg) = keys.first().and_then(|(key, _)| states.get(key)) else {
                    continue;
                };
                let ordered_group_keys = if descriptor.join_keys.is_empty() {
                    if cfg.grouping_labels.labels.is_empty() {
                        cfg.aggregated_labels.labels.clone()
                    } else {
                        cfg.grouping_labels.labels.clone()
                    }
                } else {
                    descriptor.join_keys.clone()
                };
                let mut expected_input_schema = ordered_group_keys.clone();
                expected_input_schema.push(role.clone());
                state_inputs.push(StateInputBinding {
                    semantic_role: role.clone(),
                    hidden: component.hidden,
                    output_alias: role.clone(),
                    registered_query: registered.clone(),
                    aggregation_ids,
                    source_table: cfg.table_name.clone(),
                    source_filter: cfg.spatial_filter.clone(),
                    ordered_group_keys,
                    expected_input_schema,
                });
            }
            let expected_input_count = if split_direct_state_bundle {
                direct_state_roles.len()
            } else {
                descriptor.requirements.len()
            };
            let residual = if split_direct_state_bundle {
                TypedResidualPlan::Pipeline {
                    operators: vec![TypedResidualPlan::Project {
                        columns: descriptor.result_schema.clone(),
                    }],
                }
            } else {
                descriptor.residual
            };
            OriginalQueryBinding {
                query_id: original.query_id.clone(),
                original_sql: original.sql.clone(),
                executable: state_inputs.len() == expected_input_count
                    && state_inputs
                        .iter()
                        .all(|input| !input.aggregation_ids.is_empty()),
                state_inputs,
                ordered_group_join_keys: descriptor.join_keys,
                expected_result_schema: descriptor.result_schema,
                residual,
                handler_family: descriptor.family.into(),
            }
        })
        .collect()
}

fn is_temporal_output_key(key: &str) -> bool {
    matches!(
        key.to_ascii_lowercase().as_str(),
        "hour" | "day" | "date" | "week" | "week_start" | "bucket" | "time_bucket"
    )
}

fn build_derived_observation_plans(
    dedup_map: &IndexMap<String, IntermediateAggConfig>,
    id_map: &HashMap<String, u32>,
    computed_label_cols: &IndexMap<String, ComputedLabelConfig>,
    stateful_transitions: &IndexMap<String, StatefulTransitionConfig>,
    derived_value_cols: &IndexMap<String, DerivedValueConfig>,
) -> Vec<DerivedObservationPlan> {
    let mut out = Vec::new();
    for (name, cfg) in computed_label_cols {
        let mut consumer_aggregation_ids = aggregation_ids_consuming_label(dedup_map, id_map, name);
        consumer_aggregation_ids.sort_unstable();
        consumer_aggregation_ids.dedup();
        out.push(DerivedObservationPlan {
            name: name.clone(),
            operator: cfg.r#type.clone(),
            source_columns: vec![cfg.source_col.clone()],
            output_schema: "metadata_label".to_string(),
            fanout: matches!(cfg.r#type.as_str(), "token_explode" | "token_pair_explode"),
            stateful: false,
            representation_policy: derived_policy(),
            consumer_aggregation_ids,
        });
    }
    for cfg in stateful_transitions.values() {
        let mut consumer_aggregation_ids =
            aggregation_ids_consuming_metric(dedup_map, id_map, &cfg.metric_name);
        consumer_aggregation_ids.sort_unstable();
        consumer_aggregation_ids.dedup();
        out.push(DerivedObservationPlan {
            name: cfg.metric_name.clone(),
            operator: if cfg.gap_unit.is_some() {
                "inter_arrival_gap".to_string()
            } else {
                "stateful_transition".to_string()
            },
            source_columns: vec![cfg.state_column.clone()],
            output_schema: "decoded_sample_v1".to_string(),
            fanout: false,
            stateful: true,
            representation_policy: stateful_event_policy(),
            consumer_aggregation_ids,
        });
    }
    for cfg in derived_value_cols.values() {
        let mut consumer_aggregation_ids =
            aggregation_ids_consuming_metric(dedup_map, id_map, &cfg.metric_name);
        consumer_aggregation_ids.sort_unstable();
        consumer_aggregation_ids.dedup();
        out.push(DerivedObservationPlan {
            name: cfg.metric_name.clone(),
            operator: format!("{:?}", cfg.kind),
            source_columns: vec![cfg.source_column.clone()],
            output_schema: "derived_metric_stream".to_string(),
            fanout: false,
            stateful: false,
            representation_policy: derived_policy(),
            consumer_aggregation_ids,
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

fn derived_policy() -> RepresentationPolicyPlan {
    RepresentationPolicyPlan {
        mechanism: RepresentationMechanism::PersistableDerivedObservation,
        retention: RetentionPolicyPlan::DerivedJournalWhenEnabled,
        policy: "fixed_workload_union_derivation_policy",
    }
}

fn stateful_event_policy() -> RepresentationPolicyPlan {
    RepresentationPolicyPlan {
        mechanism: RepresentationMechanism::PersistableDerivedObservation,
        retention: RetentionPolicyPlan::DerivedJournalWhenEnabled,
        policy: "persist_emitted_events_not_internal_history",
    }
}

fn maintained_policy(cfg: &IntermediateAggConfig) -> RepresentationPolicyPlan {
    let mechanism = if cfg
        .aggregation_type
        .to_string()
        .to_ascii_lowercase()
        .contains("sketch")
    {
        RepresentationMechanism::ApproximateMaintainedSketch
    } else {
        RepresentationMechanism::ExactMaintainedSummary
    };
    RepresentationPolicyPlan {
        mechanism,
        retention: RetentionPolicyPlan::SummaryCheckpoint,
        policy: "fixed_rule_based_summary_policy",
    }
}

fn aggregation_ids_consuming_label(
    dedup_map: &IndexMap<String, IntermediateAggConfig>,
    id_map: &HashMap<String, u32>,
    label: &str,
) -> Vec<u32> {
    dedup_map
        .iter()
        .filter(|(_, cfg)| {
            cfg.grouping_labels.labels.iter().any(|l| l == label)
                || cfg.aggregated_labels.labels.iter().any(|l| l == label)
                || cfg.rollup_labels.labels.iter().any(|l| l == label)
                || cfg.spatial_filter.contains(label)
        })
        .filter_map(|(key, _)| id_map.get(key).copied())
        .collect()
}

fn aggregation_ids_consuming_metric(
    dedup_map: &IndexMap<String, IntermediateAggConfig>,
    id_map: &HashMap<String, u32>,
    metric: &str,
) -> Vec<u32> {
    dedup_map
        .iter()
        .filter(|(_, cfg)| cfg.metric == metric || cfg.table_name.as_deref() == Some(metric))
        .filter_map(|(key, _)| id_map.get(key).copied())
        .collect()
}

fn requirement_from_config(
    aggregation_id: u32,
    key: &str,
    cfg: &IntermediateAggConfig,
) -> QueryRequirementPlan {
    QueryRequirementPlan {
        aggregation_id,
        deduplication_key: key.to_string(),
        source_table: cfg.table_name.clone(),
        metric: cfg.metric.clone(),
        value_column: cfg.value_column.clone(),
        source_filter: cfg.spatial_filter.clone(),
        grouping_labels: sorted_labels(&cfg.grouping_labels.labels),
        aggregated_labels: sorted_labels(&cfg.aggregated_labels.labels),
        rollup_labels: sorted_labels(&cfg.rollup_labels.labels),
        statistic: cfg.aggregation_sub_type.clone(),
        representation: cfg.aggregation_type.to_string(),
        representation_policy: maintained_policy(cfg),
        window: window_from_config(cfg),
        sketch_parameters: cfg
            .parameters
            .iter()
            .map(|(k, v)| (k.clone(), v.to_string()))
            .collect(),
    }
}

fn window_from_config(cfg: &IntermediateAggConfig) -> WindowPlan {
    WindowPlan {
        window_type: cfg.window_type.to_string(),
        window_size_ms: cfg.window_size_ms,
        slide_interval_ms: cfg.slide_interval_ms,
        offset_ms: cfg.offset_ms,
    }
}

fn sorted_labels(labels: &[String]) -> Vec<String> {
    let mut out = labels.to_vec();
    out.sort();
    out
}

fn infer_residual_plan(query: &str) -> ResidualPlan {
    let q = query.to_ascii_lowercase();
    let mut operators = Vec::new();
    if q.contains(" order by ") {
        operators.push("sort".to_string());
    }
    if q.contains(" limit ") {
        operators.push("limit".to_string());
    }
    if q.contains(" having ") {
        operators.push("having_filter".to_string());
    }
    if q.contains(" / ") || q.contains("greatest(") || q.contains("round(") {
        operators.push("arithmetic".to_string());
    }
    if q.contains(" over ") {
        operators.push("window_postprocess".to_string());
    }
    if q.contains(" in (select ") {
        operators.push("subquery_membership".to_string());
    }
    if q.contains("arrayjoin") || q.contains("array join") {
        operators.push("fanout_rewrite".to_string());
    }
    if operators.is_empty() {
        operators.push("none".to_string());
    }
    operators.sort();
    operators.dedup();
    ResidualPlan { operators }
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_types::enums::WindowType;
    use promql_utilities::data_model::KeyByLabelNames;
    use promql_utilities::query_logics::enums::AggregationType;

    fn labels(xs: &[&str]) -> KeyByLabelNames {
        KeyByLabelNames {
            labels: xs.iter().map(|s| s.to_string()).collect(),
        }
    }

    fn cfg(filter: &str) -> IntermediateAggConfig {
        cfg_with_stat(filter, AggregationType::MultipleIncrease, "count", None)
    }

    fn cfg_with_stat(
        filter: &str,
        aggregation_type: AggregationType,
        aggregation_sub_type: &str,
        value_column: Option<&str>,
    ) -> IntermediateAggConfig {
        IntermediateAggConfig {
            aggregation_type,
            aggregation_sub_type: aggregation_sub_type.to_string(),
            window_type: WindowType::Tumbling,
            window_size_ms: 60_000,
            slide_interval_ms: 60_000,
            offset_ms: 0,
            spatial_filter: filter.to_string(),
            metric: "bgp_updates".to_string(),
            table_name: Some("bgp_updates".to_string()),
            value_column: value_column.map(str::to_string),
            parameters: HashMap::new(),
            rollup_labels: labels(&[]),
            grouping_labels: labels(&["origin_as"]),
            aggregated_labels: labels(&[]),
        }
    }

    #[test]
    fn logical_plan_reports_shared_representations() {
        let mut dedup = IndexMap::new();
        let c = cfg("collector = 'rrc00'");
        let key = c.identifying_key();
        dedup.insert(key.clone(), c);
        let mut ids = HashMap::new();
        ids.insert(key.clone(), 1);
        let mut queries = IndexMap::new();
        queries.insert(
            "SELECT origin_as, count(*) FROM bgp_updates GROUP BY origin_as".to_string(),
            vec![(key.clone(), None)],
        );
        queries.insert(
            "SELECT origin_as, count(*) FROM bgp_updates GROUP BY origin_as LIMIT 10".to_string(),
            vec![(key, None)],
        );

        let plan = build_sql_workload_logical_plan(
            &dedup,
            &queries,
            &ids,
            &IndexMap::new(),
            &IndexMap::new(),
            &IndexMap::new(),
            &[],
            None,
        );
        assert_eq!(plan.sharing.registered_query_count, 2);
        assert_eq!(plan.sharing.maintained_representation_count, 1);
        assert_eq!(plan.sharing.shared_representation_count, 1);
        assert_eq!(plan.maintained_representations[0].consumer_queries.len(), 2);
    }
    #[test]
    fn workload_origin_queries_share_one_derivation_and_keep_two_summaries() {
        let mut dedup = IndexMap::new();
        let count = cfg_with_stat(
            "operation = 'A'",
            AggregationType::MultipleIncrease,
            "count",
            None,
        );
        let distinct = cfg_with_stat(
            "operation = 'A'",
            AggregationType::HLL,
            "distinct",
            Some("prefix"),
        );
        let count_key = count.identifying_key();
        let distinct_key = distinct.identifying_key();
        dedup.insert(count_key.clone(), count);
        dedup.insert(distinct_key.clone(), distinct);

        let mut ids = HashMap::new();
        ids.insert(count_key.clone(), 1);
        ids.insert(distinct_key.clone(), 2);

        let mut queries = IndexMap::new();
        queries.insert(
            "SELECT origin_as, count(*) FROM bgp_updates GROUP BY origin_as".to_string(),
            vec![(count_key, None)],
        );
        queries.insert(
            "SELECT origin_as, uniqExact(prefix) FROM bgp_updates GROUP BY origin_as".to_string(),
            vec![(distinct_key, None)],
        );

        let mut computed = IndexMap::new();
        computed.insert(
            "origin_as".to_string(),
            ComputedLabelConfig {
                r#type: "token_select".to_string(),
                source_col: "as_path".to_string(),
                tokenizer: Some("whitespace".to_string()),
                select: Some("last".to_string()),
                on_missing: Some("skip_sample".to_string()),
                ..Default::default()
            },
        );

        let plan = build_sql_workload_logical_plan(
            &dedup,
            &queries,
            &ids,
            &computed,
            &IndexMap::new(),
            &IndexMap::new(),
            &[],
            None,
        );
        assert_eq!(plan.derived_representations.len(), 1);
        let derivation = &plan.derived_representations[0];
        assert_eq!(derivation.name, "origin_as");
        assert_eq!(derivation.source_columns, vec!["as_path".to_string()]);
        assert_eq!(derivation.consumer_aggregation_ids, vec![1, 2]);
        assert_eq!(
            derivation.representation_policy.retention,
            RetentionPolicyPlan::DerivedJournalWhenEnabled
        );
        assert_eq!(plan.maintained_representations.len(), 2);
    }

    #[test]
    fn logical_plan_records_stateful_derivation_policy() {
        let mut dedup = IndexMap::new();
        let mut cfg = cfg("operation = 'A'");
        cfg.metric = "derived_path_changes".to_string();
        let key = cfg.identifying_key();
        dedup.insert(key.clone(), cfg);
        let mut ids = HashMap::new();
        ids.insert(key.clone(), 7);
        let mut queries = IndexMap::new();
        queries.insert(
            "SELECT prefix, count(*) FROM derived_path_changes GROUP BY prefix".to_string(),
            vec![(key, None)],
        );
        let mut stateful = IndexMap::new();
        stateful.insert(
            "derived_path_changes".to_string(),
            StatefulTransitionConfig {
                metric_name: "derived_path_changes".to_string(),
                partition_by: vec![
                    "collector".to_string(),
                    "peer_ip".to_string(),
                    "prefix".to_string(),
                ],
                state_column: "as_path".to_string(),
                previous_alias: "previous_path".to_string(),
                predicate: "previous_path != as_path".to_string(),
                emit_labels: vec!["prefix".to_string()],
                ..Default::default()
            },
        );

        let plan = build_sql_workload_logical_plan(
            &dedup,
            &queries,
            &ids,
            &IndexMap::new(),
            &stateful,
            &IndexMap::new(),
            &[],
            None,
        );
        assert_eq!(plan.derived_representations.len(), 1);
        let d = &plan.derived_representations[0];
        assert!(d.stateful);
        assert_eq!(d.operator, "stateful_transition");
        assert_eq!(d.output_schema, "decoded_sample_v1");
        assert_eq!(
            d.representation_policy.policy,
            "persist_emitted_events_not_internal_history"
        );
        assert_eq!(d.consumer_aggregation_ids, vec![7]);
    }

    #[test]
    fn single_queries_with_same_alias_and_grouping_keep_exact_identity() {
        let q1 = "SELECT prefix_len, count(*) AS cnt FROM bgp_updates WHERE operation = 'A' GROUP BY prefix_len";
        let q2 = "SELECT prefix_len, count(*) AS cnt FROM bgp_updates WHERE operation = 'A' AND match(prefix, ':') GROUP BY prefix_len";
        let originals = vec![
            OriginalSqlQuery {
                query_id: "q044".into(),
                sql: q1.into(),
            },
            OriginalSqlQuery {
                query_id: "q047".into(),
                sql: q2.into(),
            },
        ];
        let mut bindings = IndexMap::new();
        bindings.insert(q1.to_string(), Vec::new());
        bindings.insert(q2.to_string(), Vec::new());
        let states = IndexMap::new();

        let map = build_original_query_registration_map(&originals, &bindings, &states);
        assert_eq!(map[q1].keys().cloned().collect::<Vec<_>>(), vec!["q044"]);
        assert_eq!(map[q2].keys().cloned().collect::<Vec<_>>(), vec!["q047"]);
    }

    fn descriptor(id: &str, sql: &str) -> HandlerLoweringDescriptor {
        lower_handler_descriptor(&OriginalSqlQuery {
            query_id: id.into(),
            sql: sql.into(),
        })
    }

    #[test]
    fn temporal_set_difference_preserves_direction() {
        let q142 = descriptor("q142", "SELECT DISTINCT prefix FROM bgp.bgp_updates WHERE collector = 'rrc00' AND timestamp >= '2024-01-08 00:00:00' AND timestamp < '2024-01-15 00:00:00' AND prefix NOT IN (SELECT DISTINCT prefix FROM bgp.bgp_updates WHERE collector = 'rrc00' AND timestamp >= '2024-01-01 00:00:00' AND timestamp < '2024-01-08 00:00:00') LIMIT 100");
        let q143 = descriptor("q143", "SELECT DISTINCT prefix FROM bgp.bgp_updates WHERE collector = 'rrc00' AND timestamp >= '2024-01-01 00:00:00' AND timestamp < '2024-01-08 00:00:00' AND prefix NOT IN (SELECT DISTINCT prefix FROM bgp.bgp_updates WHERE collector = 'rrc00' AND timestamp >= '2024-01-08 00:00:00' AND timestamp < '2024-01-15 00:00:00') LIMIT 100");
        let TypedResidualPlan::SemiJoin {
            windows: a,
            negated,
            ..
        } = q142.residual
        else {
            panic!("wrong residual")
        };
        let TypedResidualPlan::SemiJoin { windows: b, .. } = q143.residual else {
            panic!("wrong residual")
        };
        assert!(negated);
        assert_eq!(a[0].start, b[1].start);
        assert_eq!(a[1].start, b[0].start);
        assert_ne!(a, b);
    }

    #[test]
    fn percentage_output_is_residual_not_state() {
        let d = descriptor("q087", "SELECT operation, count(*) AS cnt, round(count(*) * 100.0 / sum(count(*)) OVER (), 2) AS pct FROM bgp.bgp_updates WHERE collector = 'rrc00' AND timestamp >= '2024-01-01 00:00:00' AND timestamp < '2024-02-01 00:00:00' GROUP BY operation");
        assert_eq!(d.requirements.len(), 1);
        assert_eq!(d.requirements[0].role, "cnt");
        assert!(
            matches!(d.residual, TypedResidualPlan::Arithmetic { kind: ArithmeticKind::PercentOfTotal, ref output_alias, .. } if output_alias == "pct")
        );
    }

    #[test]
    fn hidden_having_bundle_retains_all_inputs() {
        let d = descriptor("q113", "SELECT peer_ip, count(*) AS withdrawal_cnt FROM bgp.bgp_updates WHERE collector = 'rrc00' AND timestamp >= '2024-01-29 00:00:00' AND timestamp < '2024-01-30 00:00:00' GROUP BY peer_ip HAVING countIf(operation = 'A') = 0 AND countIf(operation = 'W') > 0 ORDER BY withdrawal_cnt DESC LIMIT 20");
        assert_eq!(d.requirements.len(), 3);
        assert_eq!(d.requirements.iter().filter(|r| r.hidden).count(), 2);
        assert!(
            matches!(d.residual, TypedResidualPlan::GroupedHaving { ref hidden_roles, .. } if hidden_roles.len() == 2)
        );
    }

    #[test]
    fn ratio_roles_and_running_order_survive_lowering() {
        let ratio = descriptor("q128", "SELECT peer_ip, countIf(operation = 'W') AS withdrawals, countIf(operation = 'A') AS announcements, countIf(operation = 'W') / greatest(countIf(operation = 'A'), 1) AS ratio FROM bgp.bgp_updates WHERE collector = 'rrc00' AND timestamp >= '2024-01-15 00:00:00' AND timestamp < '2024-01-16 00:00:00' GROUP BY peer_ip HAVING announcements + withdrawals > 20 ORDER BY ratio DESC LIMIT 20");
        assert!(
            matches!(ratio.residual, TypedResidualPlan::Arithmetic { ref numerator_role, denominator_role: Some(ref d), denominator_floor: Some(1.0), .. } if numerator_role == "withdrawals" && d == "announcements")
        );
        let running = descriptor("q191", "SELECT peer_asn, cnt, sum(cnt) OVER (ORDER BY cnt DESC) AS running_total FROM (SELECT peer_asn, count(*) AS cnt FROM bgp.bgp_updates WHERE collector = 'rrc00' AND timestamp >= '2024-01-01 00:00:00' AND timestamp < '2024-02-01 00:00:00' GROUP BY peer_asn) ORDER BY cnt DESC LIMIT 40");
        assert!(
            matches!(running.residual, TypedResidualPlan::Cumulative { ref order_expression, ascending: false, .. } if order_expression == "cnt")
        );
    }

    #[test]
    fn bucketed_topn_and_stateful_history_survive_lowering() {
        let topn = descriptor("q188", "SELECT hour, prefix, cnt, rnk FROM (SELECT toStartOfHour(timestamp) AS hour, prefix, count(*) AS cnt, row_number() OVER (PARTITION BY toStartOfHour(timestamp) ORDER BY count(*) DESC) AS rnk FROM bgp.bgp_updates WHERE collector = 'rrc00' AND timestamp >= '2024-01-11 00:00:00' AND timestamp < '2024-01-12 00:00:00' GROUP BY hour, prefix) WHERE rnk <= 5 ORDER BY hour, rnk");
        assert!(
            matches!(topn.residual, TypedResidualPlan::PartitionedTopN { ref partition_keys, limit_per_partition: 5, .. } if partition_keys == &["hour"])
        );
        let transition = descriptor("q201", "SELECT peer_ip, countIf(previous_origin_asn != '' AND previous_origin_asn != origin_asn) AS origin_changes FROM (SELECT peer_ip, prefix, splitByChar(' ', as_path)[-1] AS origin_asn, lagInFrame(splitByChar(' ', as_path)[-1]) OVER (PARTITION BY peer_ip, prefix ORDER BY timestamp) AS previous_origin_asn FROM bgp.bgp_updates WHERE collector = 'rrc00' AND operation = 'A' AND timestamp >= '2024-01-10 00:00:00' AND timestamp < '2024-01-11 00:00:00') GROUP BY peer_ip ORDER BY origin_changes DESC LIMIT 20");
        assert!(
            matches!(transition.residual, TypedResidualPlan::StatefulHistory { ref partition_keys, ref predecessor_alias, .. } if partition_keys == &["peer_ip", "prefix"] && predecessor_alias.as_deref() == Some("previous_origin_asn"))
        );
    }

    #[test]
    fn lag_gap_keeps_history_and_output_windows() {
        let d = descriptor("q114", "SELECT peer_ip, quantile(0.5)(gap) AS median_gap_seconds FROM (SELECT peer_ip, timestamp, dateDiff('second', lagInFrame(timestamp) OVER (PARTITION BY peer_ip ORDER BY timestamp), timestamp) AS gap FROM bgp.bgp_updates WHERE collector = 'rrc00' AND timestamp < '2024-01-08 00:00:00') WHERE timestamp >= '2024-01-07 00:00:00' AND timestamp < '2024-01-08 00:00:00' AND gap > 0 GROUP BY peer_ip ORDER BY median_gap_seconds LIMIT 30");
        let TypedResidualPlan::StatefulHistory {
            history_window,
            output_window,
            state_column,
            ..
        } = d.residual
        else {
            panic!("wrong residual")
        };
        assert_eq!(state_column, "timestamp");
        assert_eq!(history_window.end, "2024-01-08 00:00:00");
        assert_eq!(output_window.start, "2024-01-07 00:00:00");
        assert_eq!(output_window.end, "2024-01-08 00:00:00");
    }

    #[test]
    fn multiline_w1_w2_w3_queries_keep_typed_outputs_and_roles() {
        let cases = [
            (
                "q009",
                "SELECT splitByChar(' ', as_path)[-1] AS origin_as, count(*) AS announcements\nFROM bgp.bgp_updates\nWHERE collector = 'rrc00' AND operation = 'A' AND timestamp >= '2024-01-02 00:10:00' AND timestamp < '2024-01-02 00:30:00'\nGROUP BY origin_as ORDER BY announcements DESC LIMIT 20;",
                vec!["origin_as", "announcements"],
                vec!["announcements"],
            ),
            (
                "q012",
                "SELECT toDate(timestamp) AS day, uniqExact(prefix) AS distinct_prefixes\nFROM bgp.bgp_updates\nWHERE collector = 'rrc00' AND timestamp >= '2024-01-02 00:10:00' AND timestamp < '2024-01-02 00:30:00'\nGROUP BY day ORDER BY day;",
                vec!["day", "distinct_prefixes"],
                vec!["distinct_prefixes"],
            ),
            (
                "q022",
                "SELECT prefix, uniqExact(splitByChar(' ', as_path)[-1]) AS distinct_origins\nFROM bgp.bgp_updates\nWHERE collector = 'rrc00' AND operation = 'A' AND timestamp >= '2024-01-02 00:10:00' AND timestamp < '2024-01-02 00:30:00'\nGROUP BY prefix HAVING distinct_origins > 1 ORDER BY distinct_origins DESC LIMIT 50;",
                vec!["prefix", "distinct_origins"],
                vec!["distinct_origins"],
            ),
            (
                "q067",
                "SELECT arrayJoin(arrayZip(arraySlice(splitByChar(' ', as_path), 1, length(splitByChar(' ', as_path)) - 1), arraySlice(splitByChar(' ', as_path), 2, length(splitByChar(' ', as_path)) - 1))) AS as_edge, count(*) AS cnt\nFROM bgp.bgp_updates\nWHERE collector = 'rrc00' AND operation = 'A' AND timestamp >= '2024-01-02 00:10:00' AND timestamp < '2024-01-02 00:30:00' AND length(splitByChar(' ', as_path)) > 1\nGROUP BY as_edge ORDER BY cnt DESC LIMIT 50;",
                vec!["as_edge", "cnt"],
                vec!["cnt"],
            ),
        ];
        for (id, sql, expected_schema, expected_roles) in cases {
            let d = descriptor(id, sql);
            assert_eq!(select_aliases(sql), expected_schema, "{id}");
            assert_eq!(
                d.requirements
                    .into_iter()
                    .map(|r| r.role)
                    .collect::<Vec<_>>(),
                expected_roles,
                "{id}"
            );
        }

        let q133 = descriptor(
            "q133",
            "SELECT toStartOfWeek(timestamp) AS week_start, count(*) AS moas_prefix_count\nFROM (SELECT toStartOfWeek(timestamp) AS timestamp, prefix, uniqExact(splitByChar(' ', as_path)[-1]) AS origins FROM bgp.bgp_updates WHERE collector = 'rrc00' AND operation = 'A' AND timestamp >= '2024-01-02 00:10:00' AND timestamp < '2024-01-02 00:30:00' GROUP BY timestamp, prefix HAVING origins > 1)\nGROUP BY week_start ORDER BY week_start;",
        );
        assert_eq!(q133.family, "weekly_moas_histogram");
        assert_eq!(q133.result_schema, vec!["week_start", "moas_prefix_count"]);
        assert_eq!(q133.requirements[0].role, "origins");
    }

    #[test]
    fn bucketed_countif_binding_keeps_one_role_per_selected_state() {
        let sql = "SELECT toDate(timestamp) AS day, \
                   countIf(operation = 'A') AS announcements, \
                   countIf(operation = 'W') AS withdrawals \
                   FROM bgp.bgp_updates WHERE collector = 'rrc00' \
                   AND timestamp >= '2024-01-02 00:00:00' \
                   AND timestamp < '2024-01-03 00:00:00' \
                   GROUP BY day ORDER BY day";
        let mut announcement = cfg_with_stat(
            "collector = 'rrc00' AND operation = 'A'",
            AggregationType::MultipleSum,
            "count",
            Some("__event_count__"),
        );
        announcement.grouping_labels = labels(&[]);
        let mut withdrawal = cfg_with_stat(
            "collector = 'rrc00' AND operation = 'W'",
            AggregationType::MultipleSum,
            "count",
            Some("__event_count__"),
        );
        withdrawal.grouping_labels = labels(&[]);
        let announcement_key = announcement.identifying_key();
        let withdrawal_key = withdrawal.identifying_key();
        let states = IndexMap::from([
            (announcement_key.clone(), announcement),
            (withdrawal_key.clone(), withdrawal),
        ]);
        let ids = HashMap::from([(announcement_key.clone(), 23), (withdrawal_key.clone(), 24)]);
        let registrations = IndexMap::from([(
            sql.to_string(),
            vec![(announcement_key, None), (withdrawal_key, None)],
        )]);
        let originals = vec![OriginalSqlQuery {
            query_id: "q120".into(),
            sql: sql.into(),
        }];

        let plan = build_sql_workload_logical_plan(
            &states,
            &registrations,
            &ids,
            &IndexMap::new(),
            &IndexMap::new(),
            &IndexMap::new(),
            &originals,
            None,
        );
        let binding = &plan.original_query_bindings[0];
        assert!(binding.executable);
        assert_eq!(
            binding.expected_result_schema,
            ["day", "announcements", "withdrawals"]
        );
        assert_eq!(
            binding
                .state_inputs
                .iter()
                .map(|input| input.aggregation_ids.clone())
                .collect::<Vec<_>>(),
            vec![vec![23], vec![24]]
        );
        assert_eq!(
            binding
                .state_inputs
                .iter()
                .map(|input| input.semantic_role.as_str())
                .collect::<Vec<_>>(),
            vec!["announcements", "withdrawals"]
        );
        assert!(matches!(
            &binding.residual,
            TypedResidualPlan::Pipeline { operators }
                if matches!(operators.as_slice(), [TypedResidualPlan::Project { columns }]
                    if columns == &["day", "announcements", "withdrawals"])
        ));
    }

    #[test]
    fn direct_mixed_aggregate_bundle_keeps_one_role_per_selected_state() {
        let sql = "SELECT toStartOfHour(timestamp) AS hour, \
                   count(*) AS updates, \
                   countIf(operation = 'A') AS announcements, \
                   countIf(operation = 'W') AS withdrawals, \
                   uniqExact(prefix) AS affected_prefixes \
                   FROM bgp.bgp_updates WHERE collector = 'rrc00' \
                   AND timestamp >= '2024-01-02 00:00:00' \
                   AND timestamp < '2024-01-03 00:00:00' \
                   GROUP BY hour ORDER BY hour";
        let mut all = cfg_with_stat(
            "collector = 'rrc00'",
            AggregationType::MultipleSum,
            "count",
            Some("__event_count__"),
        );
        all.grouping_labels = labels(&[]);
        let mut announcements = cfg_with_stat(
            "collector = 'rrc00' AND operation = 'A'",
            AggregationType::MultipleSum,
            "count",
            Some("__event_count__"),
        );
        announcements.grouping_labels = labels(&[]);
        let mut withdrawals = cfg_with_stat(
            "collector = 'rrc00' AND operation = 'W'",
            AggregationType::MultipleSum,
            "count",
            Some("__event_count__"),
        );
        withdrawals.grouping_labels = labels(&[]);
        let mut prefixes = cfg_with_stat(
            "collector = 'rrc00'",
            AggregationType::SetAggregator,
            "",
            Some("prefix"),
        );
        prefixes.grouping_labels = labels(&[]);

        let configs = vec![all, announcements, withdrawals, prefixes];
        let mut states = IndexMap::new();
        let mut ids = HashMap::new();
        let mut keys = Vec::new();
        for (offset, cfg) in configs.into_iter().enumerate() {
            let key = cfg.identifying_key();
            ids.insert(key.clone(), (offset + 1) as u32);
            keys.push((key.clone(), None));
            states.insert(key, cfg);
        }
        let registrations = IndexMap::from([(sql.to_string(), keys)]);
        let originals = vec![OriginalSqlQuery {
            query_id: "U01".into(),
            sql: sql.into(),
        }];

        let plan = build_sql_workload_logical_plan(
            &states,
            &registrations,
            &ids,
            &IndexMap::new(),
            &IndexMap::new(),
            &IndexMap::new(),
            &originals,
            None,
        );
        let binding = &plan.original_query_bindings[0];
        assert!(binding.executable);
        assert_eq!(
            binding
                .state_inputs
                .iter()
                .map(|input| input.semantic_role.as_str())
                .collect::<Vec<_>>(),
            vec![
                "updates",
                "announcements",
                "withdrawals",
                "affected_prefixes"
            ]
        );
        assert_eq!(
            binding
                .state_inputs
                .iter()
                .map(|input| input.aggregation_ids.clone())
                .collect::<Vec<_>>(),
            vec![vec![1], vec![2], vec![3], vec![4]]
        );
        assert_eq!(
            binding.expected_result_schema,
            [
                "hour",
                "updates",
                "announcements",
                "withdrawals",
                "affected_prefixes"
            ]
        );
    }

    #[test]
    fn select_distinct_and_group_array_use_existing_exact_set_handlers() {
        let distinct = descriptor(
            "q018",
            "SELECT DISTINCT prefix\nFROM bgp.bgp_updates\nWHERE collector = 'rrc00' AND operation = 'A' AND timestamp >= '2024-01-02 00:10:00' AND timestamp < '2024-01-02 00:30:00' ORDER BY prefix LIMIT 200;",
        );
        assert_eq!(distinct.family, "select_distinct");
        assert_eq!(distinct.result_schema, vec!["prefix"]);
        assert_eq!(distinct.requirements[0].role, "__distinct_count__");

        let group_array = descriptor(
            "q116",
            "SELECT prefix, uniqExact(splitByChar(' ', as_path)[-1]) AS distinct_origins, groupArray(DISTINCT splitByChar(' ', as_path)[-1]) AS origins\nFROM bgp.bgp_updates\nWHERE collector = 'rrc00' AND operation = 'A' AND timestamp >= '2024-01-02 00:10:00' AND timestamp < '2024-01-02 00:30:00'\nGROUP BY prefix HAVING distinct_origins >= 3 ORDER BY distinct_origins DESC LIMIT 30;",
        );
        assert_eq!(
            group_array.result_schema,
            vec!["prefix", "distinct_origins", "origins"]
        );
        assert_eq!(
            group_array
                .requirements
                .iter()
                .map(|r| r.role.as_str())
                .collect::<Vec<_>>(),
            vec!["distinct_origins", "origins"]
        );
        assert!(group_array.requirements[1]
            .surrogate
            .contains("__group_array_distinct_count__"));
    }

    fn one_state_validation_fixture() -> (
        SqlWorkloadLogicalPlan,
        IndexMap<String, IntermediateAggConfig>,
        IndexMap<String, Vec<(String, Option<u64>)>>,
        HashMap<String, u32>,
    ) {
        let sql = "SELECT origin_as, count(*) AS cnt FROM bgp_updates GROUP BY origin_as";
        let state = cfg("");
        let key = state.identifying_key();
        let states = IndexMap::from([(key.clone(), state)]);
        let registrations = IndexMap::from([(sql.to_string(), vec![(key.clone(), None)])]);
        let ids = HashMap::from([(key, 1)]);
        let originals = vec![OriginalSqlQuery {
            query_id: "q001".into(),
            sql: sql.into(),
        }];
        let plan = build_sql_workload_logical_plan(
            &states,
            &registrations,
            &ids,
            &IndexMap::new(),
            &IndexMap::new(),
            &IndexMap::new(),
            &originals,
            None,
        );
        (plan, states, registrations, ids)
    }

    #[test]
    fn validation_rejects_group_key_physical_schema_mismatch() {
        let (mut plan, states, registrations, ids) = one_state_validation_fixture();
        plan.original_query_bindings[0].state_inputs[0].ordered_group_keys = vec!["prefix".into()];
        let error =
            validate_selected_workload_plan(&plan, &states, &registrations, &ids).unwrap_err();
        assert!(error.contains("expects group keys"));
        assert!(error.contains("prefix"));
    }

    #[test]
    fn validation_rejects_missing_required_role_state() {
        let (mut plan, states, registrations, ids) = one_state_validation_fixture();
        plan.original_query_bindings[0].executable = false;
        plan.original_query_bindings[0].state_inputs[0]
            .aggregation_ids
            .clear();
        let error =
            validate_selected_workload_plan(&plan, &states, &registrations, &ids).unwrap_err();
        assert!(error.contains("missing one or more semantic roles"));
        assert!(error.contains("has no selected state"));
    }
}
