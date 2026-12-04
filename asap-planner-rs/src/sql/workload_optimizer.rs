//! Workload-level physical representation selection for SQL.
//!
//! This module runs after SQL lowering has recovered logical requirements and
//! before aggregation IDs/YAML are emitted. It does not change derivation
//! lowering. CMS width/depth and HLL precision are physical-plan choices;
//! heap capacity and KLL k remain fixed by their existing policies.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Instant;

use asap_types::{
    computed_label::ComputedLabelConfig,
    derived_value::{DerivedValueConfig, DerivedValueKind},
    stateful_transition::StatefulTransitionConfig,
};
use good_lp::{microlp, variable, Expression, ProblemVariables, Solution, SolverModel};
use indexmap::IndexMap;
use promql_utilities::query_logics::enums::AggregationType;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{error::ControllerError, planner::agg_config::IntermediateAggConfig};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkloadPlannerMode {
    Greedy,
    Optimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkloadEstimates {
    pub estimated_rows_per_window: f64,
    pub estimated_groups: f64,
    pub estimated_distinct_values_per_group: f64,
    pub query_frequency: f64,
    pub derivation_fanout: f64,
    /// Time basis used to turn each query's declared cadence into executions
    /// per cost horizon for the serving-cost objective. The maintenance model
    /// assumes `estimated_rows_per_window` is the number of rows ingested over
    /// this same planning horizon.
    pub query_cost_horizon_ms: u64,
}

impl Default for WorkloadEstimates {
    fn default() -> Self {
        Self {
            estimated_rows_per_window: 1_000_000.0,
            estimated_groups: 10_000.0,
            estimated_distinct_values_per_group: 100.0,
            query_frequency: 1.0,
            derivation_fanout: 1.0,
            query_cost_horizon_ms: 3_600_000,
        }
    }
}

/// All constants and unit conversions used by the first cost model live here.
/// The three weights convert raw components into the scalar objective. Exact
/// entry-byte estimates are explicit inputs rather than hidden placeholders.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkloadCostWeights {
    pub state_cost_weight: f64,
    pub maintenance_cost_weight: f64,
    pub derivation_cost_weight: f64,
    /// Conversion from analytical query work units into the scalar planner
    /// objective. The default matches the maintenance-work conversion so one
    /// counted serving primitive and one counted state update have the same
    /// uncalibrated analytical weight. Zero is the resource-only ablation.
    pub query_serving_cost_weight: f64,
    pub exact_map_entry_bytes: f64,
    pub exact_set_entry_bytes: f64,
    pub heap_entry_bytes: f64,
    pub hll_fixed_bytes: f64,
    pub cms_fixed_bytes: f64,
    pub cms_heap_fixed_bytes: f64,
    pub multiple_sum_fixed_bytes: f64,
    pub set_fixed_bytes: f64,
    pub delta_set_fixed_bytes: f64,
}

impl Default for WorkloadCostWeights {
    fn default() -> Self {
        Self {
            state_cost_weight: 1.0 / 1024.0,
            maintenance_cost_weight: 1.0 / 1_000_000.0,
            derivation_cost_weight: 1.0 / 1_000_000.0,
            query_serving_cost_weight: 1.0 / 1_000_000.0,
            // Measured with size_of in accumulator_factory on the target build.
            // Dynamic String payloads are not included, matching the runtime's
            // maintained_state_estimated_bytes convention.
            exact_map_entry_bytes: 32.0, // KeyByLabelValues (24) + f64 (8)
            exact_set_entry_bytes: 24.0, // KeyByLabelValues wrapper
            heap_entry_bytes: 32.0,      // CmsHeapItem: String wrapper + f64
            hll_fixed_bytes: 56.0,
            cms_fixed_bytes: 160.0,
            cms_heap_fixed_bytes: 272.0,
            multiple_sum_fixed_bytes: 48.0,
            set_fixed_bytes: 48.0,
            delta_set_fixed_bytes: 96.0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkloadPlannerOptions {
    pub mode: WorkloadPlannerMode,
    pub estimates: WorkloadEstimates,
    pub weights: WorkloadCostWeights,
    /// Optional CMS additive stream-mass bound epsilon. This is deliberately
    /// not described or tested as per-key relative error.
    pub max_cms_additive_error: Option<f64>,
    pub max_cms_failure_probability: Option<f64>,
    pub max_hll_relative_std_error: Option<f64>,
    /// Maximum estimated retained bytes for automatically placed local exact
    /// keyed state. Queries marked `execution: auto` whose unique, non-shared
    /// exact set/map state exceeds this budget are routed to the SQL backend.
    /// `None` disables automatic backend placement.
    pub max_local_exact_set_state_bytes: Option<f64>,
    /// Deprecated compatibility field. Assignment-aware, frequency-weighted
    /// planning is now the production path for both exact and greedy modes;
    /// use a zero query-serving weight for the former resource-only ablation.
    #[serde(default)]
    pub experimental_frequency_weighted_serving_cost: bool,
}

impl Default for WorkloadPlannerOptions {
    fn default() -> Self {
        Self {
            mode: WorkloadPlannerMode::Greedy,
            estimates: Default::default(),
            weights: Default::default(),
            max_cms_additive_error: None,
            max_cms_failure_probability: None,
            max_hll_relative_std_error: None,
            max_local_exact_set_state_bytes: None,
            experimental_frequency_weighted_serving_cost: false,
        }
    }
}

/// Per-query inputs to the serving proxy. Frequencies are
/// normalized to `query_cost_horizon_ms`; pane counts come from the unchanged
/// temporal planner, so baseline and experimental runs see the same temporal
/// organization.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct QueryServingProfile {
    pub executions_per_cost_horizon: f64,
    pub estimated_panes_per_execution: u32,
}

/// Estimate bytes retained by one exact-set physical state, including all
/// circular panes. This deliberately uses the same explicit state constants
/// as the workload cost model. A scalar set has one outer group; a grouped
/// set uses the workload's configured group estimate.
pub(crate) fn estimated_retained_exact_set_bytes(
    cfg: &IntermediateAggConfig,
    cleanup: Option<u64>,
    options: &WorkloadPlannerOptions,
) -> Option<f64> {
    if cfg.aggregation_type != AggregationType::SetAggregator {
        return None;
    }
    let grouped = !cfg.grouping_labels.labels.is_empty() || !cfg.rollup_labels.labels.is_empty();
    let groups = if grouped {
        options.estimates.estimated_groups.max(1.0)
    } else {
        1.0
    };
    let bytes_per_group = options.weights.set_fixed_bytes
        + options
            .estimates
            .estimated_distinct_values_per_group
            .max(1.0)
            * options.weights.exact_set_entry_bytes;
    Some(groups * bytes_per_group * cleanup.unwrap_or(1).max(1) as f64)
}

/// Estimate retained bytes for an exact keyed counter across all circular
/// panes. Exact top-k requires this full map before sorting and limiting; it
/// must obey the same local-state budget as exact member sets.
fn estimated_retained_exact_map_bytes(
    cfg: &IntermediateAggConfig,
    cleanup: Option<u64>,
    options: &WorkloadPlannerOptions,
) -> Option<f64> {
    if cfg.aggregation_type != AggregationType::MultipleSum {
        return None;
    }
    // MultipleSum has the same two-level physical layout as SetAggregator:
    // `grouping_labels`/`rollup_labels` select outer store groups, while
    // `aggregated_labels` are keys inside each group's exact map.  A normal
    // top-k query (`GROUP BY origin_asn ORDER BY count(*)`) has no outer
    // grouping and therefore owns one exact map, not `estimated_groups`
    // separate maps.  Charging both dimensions multiplied the estimate by
    // `estimated_groups` and could route modest exact top-k states to the
    // backend even when they fit comfortably in the local budget.
    let grouped = !cfg.grouping_labels.labels.is_empty() || !cfg.rollup_labels.labels.is_empty();
    let groups = if grouped {
        options.estimates.estimated_groups.max(1.0)
    } else {
        1.0
    };
    let bytes_per_group = options.weights.multiple_sum_fixed_bytes
        + options
            .estimates
            .estimated_distinct_values_per_group
            .max(1.0)
            * options.weights.exact_map_entry_bytes;
    Some(groups * bytes_per_group * cleanup.unwrap_or(1).max(1) as f64)
}

/// Estimate the local exact state required by a logical aggregate before the
/// workload optimizer chooses its physical representation.  Exact member sets
/// retain their set state directly. Exact top-k queries retain the full keyed
/// count/sum map before sorting and limiting, even when their initial lowered
/// representation is a bounded heap sketch.
pub(crate) fn estimated_retained_local_exact_bytes(
    cfg: &IntermediateAggConfig,
    cleanup: Option<u64>,
    options: &WorkloadPlannerOptions,
) -> Option<f64> {
    if let Some(bytes) = estimated_retained_exact_set_bytes(cfg, cleanup, options) {
        return Some(bytes);
    }
    if family(cfg) != Family::TopK && cfg.aggregation_type != AggregationType::MultipleSum {
        return None;
    }
    let exact_subtype = if cfg
        .parameters
        .get("count_events")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        "count"
    } else {
        "sum"
    };
    let exact = exact_keyed(cfg.clone(), exact_subtype);
    estimated_retained_exact_map_bytes(&exact, cleanup, options)
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "contract", rename_all = "snake_case")]
enum AccuracyContract {
    Exact,
    CmsAdditiveStream { epsilon: f64, delta: f64 },
    HllRelativeStdError { relative_standard_error: f64 },
    FixedRequiredRepresentation { reason: String },
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CostBreakdown {
    pub state_cost: f64,
    pub maintenance_cost: f64,
    pub derivation_cost: f64,
    pub serving_cost: f64,
    pub scalar_score: f64,
}

#[derive(Debug, Clone, Default, Serialize)]
struct ObjectiveBreakdown {
    original_scalar_score: f64,
    serving_work_units: f64,
    weighted_serving_cost: f64,
    extended_scalar_score: f64,
}

#[derive(Debug, Clone, Serialize)]
struct AssignmentReport {
    requirement: String,
    requirement_index: usize,
    candidate: String,
    representation: Vec<String>,
    executions_per_cost_horizon: f64,
    estimated_panes_per_execution: f64,
    serving_work_units: f64,
    weighted_serving_cost: f64,
}

#[derive(Debug, Clone)]
struct Requirement {
    id: String,
    query: String,
    original_queries: BTreeMap<String, Vec<String>>,
    cleanup: Option<u64>,
    base: IntermediateAggConfig,
    family: Family,
    derivations: BTreeSet<String>,
    /// True when at least one original query covered by this requirement has
    /// an exact (accuracy_sla = 1.0) contract.  Approximate physical states
    /// must never satisfy such a requirement, even when they meet the
    /// workload-wide sketch error ceiling.
    exact_required: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Family {
    Count,
    Sum,
    Cardinality,
    TopK,
    Other,
}

#[derive(Debug, Clone)]
struct Candidate {
    id: String,
    configs: Vec<IntermediateAggConfig>,
    covers: BTreeSet<String>,
    /// Compatibility is represented by concrete requirement instances, never
    /// inferred from a statistical family or display string.
    requirement_indices: BTreeSet<usize>,
    derivations: BTreeSet<String>,
    accuracy: AccuracyContract,
    fixed: CostBreakdown,
    approximate: bool,
    exact_required: bool,
    accuracy_feasible: bool,
    dominated_by: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
struct CandidateReport {
    id: String,
    representations: Vec<String>,
    coverage: Vec<String>,
    coverage_instances: Vec<usize>,
    derivations: Vec<String>,
    accuracy: AccuracyContract,
    costs: CostBreakdown,
    approximate: bool,
    exact_required: bool,
    accuracy_feasible: bool,
    dominated_by: Option<String>,
    physical_states: Vec<Value>,
}

#[derive(Debug, Clone, Serialize)]
struct SelectionStep {
    candidate: String,
    newly_covered: Vec<String>,
    marginal_cost: f64,
    coverage_per_marginal_cost: f64,
}

fn num(cfg: &IntermediateAggConfig, key: &str, default: u64) -> u64 {
    cfg.parameters
        .get(key)
        .and_then(Value::as_u64)
        .unwrap_or(default)
        .max(1)
}

fn family(cfg: &IntermediateAggConfig) -> Family {
    if cfg.aggregation_type == AggregationType::CountMinSketchWithHeap
        || cfg.aggregation_sub_type == "topk"
    {
        Family::TopK
    } else if cfg.aggregation_sub_type == "count" {
        Family::Count
    } else if cfg.aggregation_sub_type == "sum" {
        Family::Sum
    } else if matches!(
        cfg.aggregation_type,
        AggregationType::HLL | AggregationType::SetAggregator
    ) {
        Family::Cardinality
    } else {
        Family::Other
    }
}

fn derived_dependencies(
    cfg: &IntermediateAggConfig,
    labels: &IndexMap<String, ComputedLabelConfig>,
    transitions: &IndexMap<String, StatefulTransitionConfig>,
    values: &IndexMap<String, DerivedValueConfig>,
) -> BTreeSet<String> {
    let used: HashSet<&str> = cfg
        .grouping_labels
        .labels
        .iter()
        .chain(&cfg.aggregated_labels.labels)
        .chain(&cfg.rollup_labels.labels)
        .map(String::as_str)
        .collect();
    let mut out = BTreeSet::new();
    for name in labels.keys() {
        if used.contains(name.as_str()) {
            out.insert(format!("label:{name}"));
        }
    }
    for name in transitions.keys() {
        if cfg.metric == *name || cfg.table_name.as_deref() == Some(name) {
            out.insert(format!("stateful:{name}"));
        }
    }
    for name in values.keys() {
        if cfg.metric == *name || cfg.table_name.as_deref() == Some(name) {
            out.insert(format!("value:{name}"));
        }
    }
    out
}

fn recover_requirements(
    states: &IndexMap<String, IntermediateAggConfig>,
    bindings: &IndexMap<String, Vec<(String, Option<u64>)>>,
    labels: &IndexMap<String, ComputedLabelConfig>,
    transitions: &IndexMap<String, StatefulTransitionConfig>,
    values: &IndexMap<String, DerivedValueConfig>,
    original_query_map: &HashMap<String, BTreeMap<String, Vec<String>>>,
    exact_query_ids: &HashSet<String>,
) -> Vec<Requirement> {
    let mut out = Vec::new();
    for (query, keys) in bindings.iter() {
        for (state_index, (key, cleanup)) in keys.iter().enumerate() {
            let Some(cfg) = states.get(key) else { continue };
            if cfg.aggregation_type == AggregationType::DeltaSetAggregator {
                continue;
            }
            let original_queries = original_query_map.get(query).cloned().unwrap_or_default();
            let exact_required = original_queries
                .keys()
                .any(|query_id| exact_query_ids.contains(query_id));
            let stable_owner = original_queries
                .keys()
                .next()
                .cloned()
                .unwrap_or_else(|| "unbound".into());
            let role = original_queries
                .values()
                .next()
                .map(|roles| roles.join("+"))
                .unwrap_or_else(|| format!("{:?}", family(cfg)).to_lowercase());
            let fingerprint =
                stable_requirement_fingerprint(query, &cfg.identifying_key(), state_index);
            out.push(Requirement {
                id: format!(
                    "{stable_owner}:{role}:{}:{fingerprint:016x}",
                    state_index + 1
                ),
                query: query.clone(),
                original_queries,
                cleanup: *cleanup,
                family: family(cfg),
                base: cfg.clone(),
                derivations: derived_dependencies(cfg, labels, transitions, values),
                exact_required,
            });
        }
    }
    // Canonicalize a redundant derived-value source only when the workload
    // already contains the physically equivalent base-stream exact set. This
    // recovers real cross-role sharing without changing standalone states'
    // source routing.
    let raw_keys: Vec<String> = out.iter().map(|r| r.base.identifying_key()).collect();
    for i in 0..out.len() {
        let mut canonical = out[i].base.clone();
        if canonicalize_redundant_exact_set_source(&mut canonical, values)
            && raw_keys
                .iter()
                .enumerate()
                .any(|(j, key)| j != i && *key == canonical.identifying_key())
        {
            out[i].derivations = derived_dependencies(&canonical, labels, transitions, values);
            out[i].base = canonical;
        }
    }
    out
}

/// Stable FNV-1a identity for a concrete lowered requirement. Human-readable
/// owner/role prefixes are useful in reports, but are not unique for repeated
/// helper registrations. The fingerprint includes the registered SQL, the
/// physical semantic key recovered from lowering, and the state position.
fn stable_requirement_fingerprint(query: &str, state_key: &str, state_index: usize) -> u64 {
    let mut hash = 0xcbf29ce484222325_u64;
    for byte in query
        .bytes()
        .chain(std::iter::once(0xff))
        .chain(state_key.bytes())
        .chain(std::iter::once(0xfe))
        .chain(state_index.to_le_bytes())
    {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// Exact SetAggregator state depends on its member label, not on the row's
/// numeric sample value. A Numeric derived-value stream which merely
/// re-emits that same member column is therefore an implementation routing
/// artifact rather than part of the set's physical identity. Canonicalize
/// only that narrow case onto the underlying base event stream.
fn canonicalize_redundant_exact_set_source(
    cfg: &mut IntermediateAggConfig,
    values: &IndexMap<String, DerivedValueConfig>,
) -> bool {
    if cfg.aggregation_type != AggregationType::SetAggregator
        || cfg.aggregated_labels.labels.len() != 1
    {
        return false;
    }
    let Some(derived) = values.get(&cfg.metric) else {
        return false;
    };
    if derived.kind != DerivedValueKind::Numeric
        || cfg.table_name.as_deref() != Some(derived.metric_name.as_str())
        || cfg.aggregated_labels.labels[0] != derived.source_column
    {
        return false;
    }
    let prefix = format!("derived_value_{}_", derived.source_column);
    let Some(base_metric) = derived.metric_name.strip_prefix(&prefix) else {
        return false;
    };
    if base_metric.is_empty() {
        return false;
    }
    cfg.metric = base_metric.to_string();
    cfg.table_name = Some(base_metric.to_string());
    cfg.value_column = Some("__event_count__".into());
    true
}

fn exact_keyed(mut cfg: IntermediateAggConfig, subtype: &str) -> IntermediateAggConfig {
    cfg.aggregation_type = AggregationType::MultipleSum;
    cfg.aggregation_sub_type = subtype.into();
    cfg.parameters.clear();
    // MultipleSum is a self-keyed accumulator.  Keep the logical result key
    // in `aggregated_labels`, exactly as the original executable plan did.
    // Moving it into `grouping_labels` creates one scalar accumulator per
    // group; generic SQL serving then reads an empty inner key and can emit
    // only one row with a blank group column (q002).  Physical alternatives
    // must preserve the key layout expected by their runtime accumulator.
    cfg
}

const CMS_WIDTHS: [u64; 9] = [256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536];
const CMS_DEPTHS: [u64; 2] = [3, 5];
const HLL_PRECISIONS: [u64; 7] = [10, 11, 12, 13, 14, 15, 16];

fn cms(
    mut cfg: IntermediateAggConfig,
    subtype: &str,
    width: u64,
    depth: u64,
) -> IntermediateAggConfig {
    cfg.aggregation_type = AggregationType::CountMinSketch;
    cfg.aggregation_sub_type = subtype.into();
    cfg.parameters.insert("width".into(), json!(width));
    cfg.parameters.insert("depth".into(), json!(depth));
    cfg
}

fn cms_heap(mut cfg: IntermediateAggConfig, width: u64, depth: u64) -> IntermediateAggConfig {
    cfg.aggregation_type = AggregationType::CountMinSketchWithHeap;
    cfg.parameters.insert("width".into(), json!(width));
    cfg.parameters.insert("depth".into(), json!(depth));
    cfg
}

fn cardinality(mut cfg: IntermediateAggConfig, precision: Option<u64>) -> IntermediateAggConfig {
    cfg.aggregation_type = if precision.is_none() {
        AggregationType::SetAggregator
    } else {
        AggregationType::HLL
    };
    cfg.aggregation_sub_type.clear();
    cfg.parameters.clear();
    if let Some(precision) = precision {
        cfg.parameters.insert("precision".into(), json!(precision));
    }
    cfg
}

fn delta_for(cfg: &IntermediateAggConfig) -> IntermediateAggConfig {
    let mut d = cfg.clone();
    d.aggregation_type = AggregationType::DeltaSetAggregator;
    d.aggregation_sub_type.clear();
    d.parameters.clear();
    d
}

fn accuracy(cfg: &IntermediateAggConfig) -> AccuracyContract {
    match cfg.aggregation_type {
        AggregationType::CountMinSketch | AggregationType::CountMinSketchWithHeap => {
            AccuracyContract::CmsAdditiveStream {
                epsilon: std::f64::consts::E / num(cfg, "width", 1024) as f64,
                delta: (-(num(cfg, "depth", 3) as f64)).exp(),
            }
        }
        AggregationType::HLL => AccuracyContract::HllRelativeStdError {
            relative_standard_error: 1.04
                / (2_f64.powi(num(cfg, "precision", 14).min(63) as i32)).sqrt(),
        },
        AggregationType::DatasketchesKLL | AggregationType::HydraKLL => {
            AccuracyContract::FixedRequiredRepresentation {
                reason: "only executable representation; rank-error contract is not yet modeled"
                    .into(),
            }
        }
        _ => AccuracyContract::Exact,
    }
}

fn feasible(contract: &AccuracyContract, o: &WorkloadPlannerOptions) -> bool {
    match contract {
        AccuracyContract::CmsAdditiveStream { epsilon, delta } => {
            o.max_cms_additive_error.is_some_and(|x| *epsilon <= x)
                && o.max_cms_failure_probability.is_some_and(|x| *delta <= x)
        }
        AccuracyContract::HllRelativeStdError {
            relative_standard_error,
        } => o
            .max_hll_relative_std_error
            .is_some_and(|x| *relative_standard_error <= x),
        _ => true,
    }
}

fn raw_state_bytes(
    cfg: &IntermediateAggConfig,
    e: &WorkloadEstimates,
    w: &WorkloadCostWeights,
) -> f64 {
    match cfg.aggregation_type {
        AggregationType::CountMinSketch => {
            e.estimated_groups.max(1.0)
                * (w.cms_fixed_bytes + (num(cfg, "width", 1024) * num(cfg, "depth", 3) * 8) as f64)
        }
        AggregationType::CountMinSketchWithHeap => {
            e.estimated_groups.max(1.0)
                * (w.cms_heap_fixed_bytes
                    + (num(cfg, "width", 1024) * num(cfg, "depth", 3) * 8) as f64
                    + num(cfg, "heapsize", 200) as f64 * w.heap_entry_bytes)
        }
        AggregationType::HLL => {
            e.estimated_groups.max(1.0)
                * (w.hll_fixed_bytes + 2_f64.powi(num(cfg, "precision", 14).min(63) as i32))
        }
        AggregationType::SetAggregator => {
            e.estimated_groups.max(1.0)
                * (w.set_fixed_bytes
                    + e.estimated_distinct_values_per_group.max(1.0) * w.exact_set_entry_bytes)
        }
        AggregationType::DeltaSetAggregator => {
            e.estimated_groups.max(1.0)
                * (w.delta_set_fixed_bytes
                    + e.estimated_distinct_values_per_group.max(1.0) * w.exact_set_entry_bytes)
        }
        AggregationType::MultipleSum => {
            e.estimated_groups.max(1.0)
                * (w.multiple_sum_fixed_bytes
                    + e.estimated_distinct_values_per_group.max(1.0) * w.exact_map_entry_bytes)
        }
        _ => e.estimated_groups.max(1.0) * w.exact_map_entry_bytes,
    }
}

fn update_factor(cfg: &IntermediateAggConfig) -> f64 {
    match cfg.aggregation_type {
        AggregationType::CountMinSketch | AggregationType::CountMinSketchWithHeap => {
            num(cfg, "depth", 3) as f64
        }
        _ => 1.0,
    }
}

fn candidate_cost(
    configs: &[IntermediateAggConfig],
    cover_count: usize,
    o: &WorkloadPlannerOptions,
) -> CostBreakdown {
    let state_cost = configs
        .iter()
        .map(|c| raw_state_bytes(c, &o.estimates, &o.weights))
        .sum();
    let maintenance_cost = configs
        .iter()
        .map(|c| o.estimates.estimated_rows_per_window * update_factor(c))
        .sum();
    let serving_cost =
        cover_count as f64 * o.estimates.query_frequency * o.estimates.estimated_groups.max(1.0);
    let scalar_score = state_cost * o.weights.state_cost_weight
        + maintenance_cost * o.weights.maintenance_cost_weight;
    CostBreakdown {
        state_cost,
        maintenance_cost,
        derivation_cost: 0.0,
        serving_cost,
        scalar_score,
    }
}

fn outer_group_count(cfg: &IntermediateAggConfig, e: &WorkloadEstimates) -> f64 {
    if cfg.grouping_labels.labels.is_empty() && cfg.rollup_labels.labels.is_empty() {
        1.0
    } else {
        e.estimated_groups.max(1.0)
    }
}

/// Analytical work performed when one stored state is merged into a query
/// result. Units deliberately count representation primitives rather than
/// claiming calibrated CPU time: counters for CMS, registers for HLL, and
/// expected entries for exact maps/sets.
fn state_merge_work(cfg: &IntermediateAggConfig, e: &WorkloadEstimates) -> f64 {
    let per_group = match cfg.aggregation_type {
        AggregationType::CountMinSketch => (num(cfg, "width", 1024) * num(cfg, "depth", 3)) as f64,
        AggregationType::CountMinSketchWithHeap => {
            (num(cfg, "width", 1024) * num(cfg, "depth", 3) + num(cfg, "heapsize", 200)) as f64
        }
        AggregationType::HLL => 2_f64.powi(num(cfg, "precision", 14).min(63) as i32),
        AggregationType::SetAggregator | AggregationType::DeltaSetAggregator => {
            e.estimated_distinct_values_per_group.max(1.0)
        }
        AggregationType::MultipleSum => e.estimated_distinct_values_per_group.max(1.0),
        _ => 1.0,
    };
    outer_group_count(cfg, e) * per_group
}

fn result_extraction_work(
    family: Family,
    primary: &IntermediateAggConfig,
    e: &WorkloadEstimates,
) -> f64 {
    let groups = outer_group_count(primary, e);
    let distinct = e.estimated_distinct_values_per_group.max(1.0);
    // Aggregated labels are keys inside one accumulator (for example the
    // `operation` values returned by a grouped count). Grouping/rollup labels
    // select outer accumulators. Scalar exact counts therefore cost one read,
    // while keyed result sets enumerate their expected keys.
    let result_rows_per_group = if primary.aggregated_labels.labels.is_empty() {
        1.0
    } else {
        distinct
    };
    let per_group = match family {
        Family::Count | Family::Sum => match primary.aggregation_type {
            AggregationType::CountMinSketch => {
                // The paired exact key set supplies candidate keys; each key
                // then performs one depth-d CMS point query.
                result_rows_per_group * (1.0 + num(primary, "depth", 3) as f64)
            }
            // Exact scalar frequency is a direct read; exact keyed output
            // enumerates only the keys actually returned.
            _ => result_rows_per_group,
        },
        Family::Cardinality => match primary.aggregation_type {
            // Hash-set cardinality is available directly after pane merging.
            AggregationType::SetAggregator => 1.0,
            // Dense HLL extraction visits its registers.
            AggregationType::HLL => 2_f64.powi(num(primary, "precision", 14).min(63) as i32),
            _ => 1.0,
        },
        Family::TopK => {
            let keys = match primary.aggregation_type {
                AggregationType::CountMinSketchWithHeap => num(primary, "heapsize", 200) as f64,
                _ => distinct,
            }
            .max(1.0);
            // Scan candidates and order them for LIMIT k. This is a proxy for
            // comparison work, not a latency prediction.
            keys * (1.0 + keys.log2())
        }
        Family::Other => 1.0,
    };
    groups * per_group
}

fn one_execution_serving_work(
    r: &Requirement,
    c: &Candidate,
    panes: u32,
    o: &WorkloadPlannerOptions,
) -> f64 {
    debug_assert_ne!(
        panes,
        u32::MAX,
        "infeasible temporal sentinel is not a pane count"
    );
    let panes = panes.max(1) as f64;
    let retrieval_work = c.configs.len() as f64 * panes;
    let merge_work = (panes - 1.0)
        * c.configs
            .iter()
            .map(|cfg| state_merge_work(cfg, &o.estimates))
            .sum::<f64>();
    let primary = c
        .configs
        .iter()
        .find(|cfg| cfg.aggregation_type != AggregationType::DeltaSetAggregator)
        .unwrap_or(&c.configs[0]);
    retrieval_work + merge_work + result_extraction_work(r.family, primary, &o.estimates)
}

fn requirement_serving_inputs(
    r: &Requirement,
    profiles: &HashMap<String, QueryServingProfile>,
    o: &WorkloadPlannerOptions,
) -> (f64, f64) {
    if r.original_queries.is_empty() {
        return (o.estimates.query_frequency.max(0.0), 1.0);
    }
    let mut executions = 0.0;
    let mut weighted_panes = 0.0;
    for query_id in r.original_queries.keys() {
        let profile = profiles
            .get(query_id)
            .cloned()
            .unwrap_or(QueryServingProfile {
                executions_per_cost_horizon: o.estimates.query_frequency.max(0.0),
                estimated_panes_per_execution: 1,
            });
        executions += profile.executions_per_cost_horizon;
        weighted_panes += profile.executions_per_cost_horizon
            * profile.estimated_panes_per_execution.max(1) as f64;
    }
    let average_panes = if executions > 0.0 {
        weighted_panes / executions
    } else {
        1.0
    };
    (executions, average_panes)
}

fn requirement_candidate_serving_work(
    r: &Requirement,
    c: &Candidate,
    profiles: &HashMap<String, QueryServingProfile>,
    o: &WorkloadPlannerOptions,
) -> f64 {
    if r.original_queries.is_empty() {
        return o.estimates.query_frequency.max(0.0) * one_execution_serving_work(r, c, 1, o);
    }
    r.original_queries
        .keys()
        .map(|query_id| {
            let profile = profiles
                .get(query_id)
                .cloned()
                .unwrap_or(QueryServingProfile {
                    executions_per_cost_horizon: o.estimates.query_frequency.max(0.0),
                    estimated_panes_per_execution: 1,
                });
            profile.executions_per_cost_horizon
                * one_execution_serving_work(r, c, profile.estimated_panes_per_execution, o)
        })
        .sum()
}

fn build_candidates(reqs: &[Requirement], o: &WorkloadPlannerOptions) -> Vec<Candidate> {
    let mut by_key: BTreeMap<String, Candidate> = BTreeMap::new();
    for (requirement_index, r) in reqs.iter().enumerate() {
        // OrderedTransition is not a generic top-k counter. Its accumulator
        // retains mergeable first/last endpoints per ordered partition so it
        // can account for pane-boundary transitions exactly. Replacing it
        // with MultipleSum or a CMS changes the statistic, so preserve this
        // required representation through workload-wide physical planning.
        let alternatives: Vec<Vec<IntermediateAggConfig>> =
            if r.base.aggregation_type == AggregationType::OrderedTransition {
                vec![vec![r.base.clone()]]
            } else {
                match r.family {
                    Family::Count => {
                        let x = exact_keyed(r.base.clone(), "count");
                        let mut xs = vec![vec![x]];
                        for width in CMS_WIDTHS {
                            for depth in CMS_DEPTHS {
                                let a = cms(r.base.clone(), "count", width, depth);
                                if feasible(&accuracy(&a), o) {
                                    xs.push(vec![delta_for(&a), a]);
                                }
                            }
                        }
                        xs
                    }
                    Family::Sum => {
                        let x = exact_keyed(r.base.clone(), "sum");
                        let mut xs = vec![vec![x]];
                        for width in CMS_WIDTHS {
                            for depth in CMS_DEPTHS {
                                let a = cms(r.base.clone(), "sum", width, depth);
                                if feasible(&accuracy(&a), o) {
                                    xs.push(vec![delta_for(&a), a]);
                                }
                            }
                        }
                        xs
                    }
                    Family::Cardinality => {
                        let mut xs = vec![vec![cardinality(r.base.clone(), None)]];
                        for precision in HLL_PRECISIONS {
                            let a = cardinality(r.base.clone(), Some(precision));
                            if feasible(&accuracy(&a), o) {
                                xs.push(vec![a]);
                            }
                        }
                        xs
                    }
                    Family::TopK => {
                        // Exact top-k is an exact keyed count/sum followed by sorting
                        // and limiting at query time.  Keeping this alternative is
                        // essential for accuracy_sla=1.0 workloads and is also often
                        // cheaper to update than a depth-d Count-Min Sketch.
                        let exact_subtype = if r
                            .base
                            .parameters
                            .get("count_events")
                            .and_then(Value::as_bool)
                            .unwrap_or(false)
                        {
                            "count"
                        } else {
                            "sum"
                        };
                        let exact = exact_keyed(r.base.clone(), exact_subtype);
                        let exact_fits_budget =
                            o.max_local_exact_set_state_bytes.is_none_or(|budget| {
                                estimated_retained_local_exact_bytes(&r.base, r.cleanup, o)
                                    .is_some_and(|bytes| bytes <= budget)
                            });
                        let mut xs = if exact_fits_budget {
                            vec![vec![exact]]
                        } else {
                            Vec::new()
                        };
                        // Explicit sketch parameters are accuracy requirements. The
                        // workload optimizer may choose a larger representation, but
                        // must not silently shrink below the configured dimensions.
                        // The CMS additive stream-mass bound alone does not guarantee
                        // a workload's relative-error or top-k-overlap contract.
                        let minimum_width = num(&r.base, "width", 1);
                        let minimum_depth = num(&r.base, "depth", 1);
                        for width in CMS_WIDTHS {
                            for depth in CMS_DEPTHS {
                                if width < minimum_width || depth < minimum_depth {
                                    continue;
                                }
                                let a = cms_heap(r.base.clone(), width, depth);
                                if feasible(&accuracy(&a), o) {
                                    // CountMinSketchWithHeap is self-keyed: its bounded heap
                                    // already contains the candidate keys needed to answer a
                                    // top-k query.  Keeping a DeltaSetAggregator alongside it
                                    // duplicated every distinct key in an unbounded exact set.
                                    // The SQL serving path deliberately does not read that
                                    // paired key store (see heap_pipeline_does_not_read_* in
                                    // the query engine), so the extra state consumed memory
                                    // without affecting results.
                                    xs.push(vec![a]);
                                }
                            }
                        }
                        xs
                    }
                    Family::Other => vec![vec![r.base.clone()]],
                }
            };
        for mut configs in alternatives {
            configs.sort_by_key(IntermediateAggConfig::identifying_key);
            let key = configs
                .iter()
                .map(IntermediateAggConfig::identifying_key)
                .collect::<Vec<_>>()
                .join("||");
            let ac = accuracy(
                configs
                    .iter()
                    .find(|c| c.aggregation_type != AggregationType::DeltaSetAggregator)
                    .unwrap(),
            );
            let accuracy_feasible = feasible(&ac, o);
            let entry = by_key.entry(key.clone()).or_insert_with(|| Candidate {
                id: String::new(),
                configs,
                covers: BTreeSet::new(),
                requirement_indices: BTreeSet::new(),
                derivations: r.derivations.clone(),
                accuracy: ac,
                fixed: CostBreakdown::default(),
                approximate: false,
                exact_required: r.exact_required,
                accuracy_feasible,
                dominated_by: None,
            });
            entry.covers.insert(r.id.clone());
            entry.requirement_indices.insert(requirement_index);
            entry.derivations.extend(r.derivations.clone());
            entry.exact_required |= r.exact_required;
        }
    }
    let mut out = Vec::new();
    for (i, (_, mut c)) in by_key.into_iter().enumerate() {
        c.id = format!("c{:04}", i + 1);
        c.fixed = candidate_cost(&c.configs, c.requirement_indices.len(), o);
        c.approximate = matches!(
            c.accuracy,
            AccuracyContract::CmsAdditiveStream { .. }
                | AccuracyContract::HllRelativeStdError { .. }
        );
        c.accuracy_feasible = feasible(&c.accuracy, o) && !(c.exact_required && c.approximate);
        out.push(c);
    }
    // Accuracy is a constraint, not an objective. Once candidates satisfy the
    // requested contract, a same-coverage alternative with no higher resource
    // component makes a more expensive parameterization irrelevant.
    for j in 0..out.len() {
        if !out[j].accuracy_feasible {
            continue;
        }
        for i in 0..out.len() {
            if i == j || !out[i].accuracy_feasible {
                continue;
            }
            let same_scope =
                out[i].covers == out[j].covers && out[i].derivations == out[j].derivations;
            let no_worse = out[i].fixed.state_cost <= out[j].fixed.state_cost
                && out[i].fixed.maintenance_cost <= out[j].fixed.maintenance_cost
                && out[i].fixed.derivation_cost <= out[j].fixed.derivation_cost;
            let strict = out[i].fixed.state_cost < out[j].fixed.state_cost
                || out[i].fixed.maintenance_cost < out[j].fixed.maintenance_cost
                || out[i].fixed.derivation_cost < out[j].fixed.derivation_cost;
            if same_scope && no_worse && strict {
                out[j].dominated_by = Some(out[i].id.clone());
                break;
            }
        }
    }
    out
}

fn derivation_raw_cost(o: &WorkloadPlannerOptions) -> f64 {
    o.estimates.estimated_rows_per_window * o.estimates.derivation_fanout.max(0.0)
}

fn physical_state_scalar(cfg: &IntermediateAggConfig, o: &WorkloadPlannerOptions) -> f64 {
    raw_state_bytes(cfg, &o.estimates, &o.weights) * o.weights.state_cost_weight
        + o.estimates.estimated_rows_per_window
            * update_factor(cfg)
            * o.weights.maintenance_cost_weight
}

fn marginal_primitive_cost(
    c: &Candidate,
    active_states: &BTreeSet<String>,
    active_derivations: &BTreeSet<String>,
    o: &WorkloadPlannerOptions,
) -> f64 {
    let states = c
        .configs
        .iter()
        .filter(|cfg| !active_states.contains(&cfg.identifying_key()))
        .map(|cfg| physical_state_scalar(cfg, o))
        .sum::<f64>();
    let derivations = c.derivations.difference(active_derivations).count() as f64
        * derivation_raw_cost(o)
        * o.weights.derivation_cost_weight;
    states + derivations
}

fn selected_primitive_cost(
    cs: &[Candidate],
    selected: &[usize],
    o: &WorkloadPlannerOptions,
) -> CostBreakdown {
    let mut states = BTreeMap::<String, &IntermediateAggConfig>::new();
    let mut derivations = BTreeSet::new();
    for i in selected {
        for cfg in &cs[*i].configs {
            states.entry(cfg.identifying_key()).or_insert(cfg);
        }
        derivations.extend(cs[*i].derivations.iter().cloned());
    }
    let state_cost = states
        .values()
        .map(|cfg| raw_state_bytes(cfg, &o.estimates, &o.weights))
        .sum::<f64>();
    let maintenance_cost = states
        .values()
        .map(|cfg| o.estimates.estimated_rows_per_window * update_factor(cfg))
        .sum::<f64>();
    let derivation_cost = derivations.len() as f64 * derivation_raw_cost(o);
    CostBreakdown {
        state_cost,
        maintenance_cost,
        derivation_cost,
        serving_cost: 0.0,
        scalar_score: state_cost * o.weights.state_cost_weight
            + maintenance_cost * o.weights.maintenance_cost_weight
            + derivation_cost * o.weights.derivation_cost_weight,
    }
}

fn select_greedy_with_assignments(
    reqs: &[Requirement],
    cs: &[Candidate],
    profiles: &HashMap<String, QueryServingProfile>,
    o: &WorkloadPlannerOptions,
) -> Result<(Vec<usize>, Vec<usize>, Vec<SelectionStep>), ControllerError> {
    let mut assignment = vec![None; reqs.len()];
    let mut deriv = BTreeSet::new();
    let mut physical_states = BTreeSet::new();
    let mut chosen = BTreeSet::new();
    let mut steps = Vec::new();
    while assignment.iter().any(Option::is_none) {
        // Deterministic marginal-cost heuristic. Each step assigns one
        // concrete requirement. Already activated states and derivations have
        // zero marginal resource cost, so subsequent requirements naturally
        // reuse them when that remains cheaper after serving work is added.
        let mut best: Option<(usize, usize, f64)> = None;
        for (requirement_index, requirement) in reqs.iter().enumerate() {
            if assignment[requirement_index].is_some() {
                continue;
            }
            for (candidate_index, candidate) in cs.iter().enumerate() {
                if !candidate.accuracy_feasible
                    || !candidate.requirement_indices.contains(&requirement_index)
                {
                    continue;
                }
                let resource = marginal_primitive_cost(candidate, &physical_states, &deriv, o);
                let serving = o.weights.query_serving_cost_weight
                    * requirement_candidate_serving_work(requirement, candidate, profiles, o);
                let contender = (requirement_index, candidate_index, resource + serving);
                if best.as_ref().is_none_or(|current| {
                    contender
                        .2
                        .total_cmp(&current.2)
                        .then_with(|| contender.0.cmp(&current.0))
                        .then_with(|| cs[contender.1].id.cmp(&cs[current.1].id))
                        .is_lt()
                }) {
                    best = Some(contender);
                }
            }
        }
        let best = best.ok_or_else(|| {
            ControllerError::PlannerError(
                "workload candidates do not cover every requirement".into(),
            )
        })?;
        let (requirement_index, candidate_index, marginal) = best;
        assignment[requirement_index] = Some(candidate_index);
        chosen.insert(candidate_index);
        deriv.extend(cs[candidate_index].derivations.clone());
        physical_states.extend(
            cs[candidate_index]
                .configs
                .iter()
                .map(IntermediateAggConfig::identifying_key),
        );
        steps.push(SelectionStep {
            candidate: cs[candidate_index].id.clone(),
            newly_covered: vec![reqs[requirement_index].id.clone()],
            marginal_cost: marginal,
            coverage_per_marginal_cost: 1.0 / marginal.max(f64::EPSILON),
        });
    }
    let selected = chosen.into_iter().collect::<Vec<_>>();
    let assignment = assignment
        .into_iter()
        .map(|candidate| candidate.expect("greedy loop assigns every requirement"))
        .collect::<Vec<_>>();
    validate_assignment(reqs, cs, &selected, &assignment)?;
    Ok((selected, assignment, steps))
}

fn select_optimal_with_assignments(
    reqs: &[Requirement],
    cs: &[Candidate],
    profiles: &HashMap<String, QueryServingProfile>,
    o: &WorkloadPlannerOptions,
) -> Result<(Vec<usize>, Vec<usize>), ControllerError> {
    let mut vars = ProblemVariables::new();
    let all_der: BTreeSet<_> = cs
        .iter()
        .filter(|candidate| candidate.accuracy_feasible)
        .flat_map(|c| c.derivations.iter().cloned())
        .collect();
    let ys: BTreeMap<_, _> = all_der
        .iter()
        .map(|d| (d.clone(), vars.add(variable().binary())))
        .collect();
    let mut state_configs: BTreeMap<String, &IntermediateAggConfig> = BTreeMap::new();
    for c in cs.iter().filter(|candidate| candidate.accuracy_feasible) {
        for cfg in &c.configs {
            state_configs.entry(cfg.identifying_key()).or_insert(cfg);
        }
    }
    let ps: BTreeMap<_, _> = state_configs
        .keys()
        .map(|k| (k.clone(), vars.add(variable().binary())))
        .collect();
    let mut assignments = Vec::new();
    for requirement_index in 0..reqs.len() {
        for (candidate_index, candidate) in cs.iter().enumerate() {
            if candidate.accuracy_feasible
                && candidate.requirement_indices.contains(&requirement_index)
            {
                assignments.push((
                    requirement_index,
                    candidate_index,
                    vars.add(variable().binary()),
                ));
            }
        }
        if !assignments
            .iter()
            .any(|(index, _, _)| *index == requirement_index)
        {
            return Err(ControllerError::PlannerError(format!(
                "no accuracy- and semantics-compatible candidate for requirement {} (instance {})",
                reqs[requirement_index].id, requirement_index
            )));
        }
    }

    let mut objective: Expression = 0.0.into();
    objective += state_configs
        .iter()
        .map(|(key, cfg)| physical_state_scalar(cfg, o) * ps[key])
        .sum::<Expression>();
    objective += ys
        .values()
        .map(|y| derivation_raw_cost(o) * o.weights.derivation_cost_weight * *y)
        .sum::<Expression>();
    objective += assignments
        .iter()
        .map(|(requirement_index, candidate_index, assignment)| {
            o.weights.query_serving_cost_weight
                * requirement_candidate_serving_work(
                    &reqs[*requirement_index],
                    &cs[*candidate_index],
                    profiles,
                    o,
                )
                * *assignment
        })
        .sum::<Expression>();
    let mut model = vars.minimise(objective).using(microlp);
    for requirement_index in 0..reqs.len() {
        let cover: Expression = assignments
            .iter()
            .filter(|(index, _, _)| *index == requirement_index)
            .map(|(_, _, assignment)| *assignment)
            .sum();
        model = model.with(cover.eq(1));
    }
    for (_, candidate_index, assignment) in &assignments {
        let candidate = &cs[*candidate_index];
        for cfg in &candidate.configs {
            model = model.with((*assignment - ps[&cfg.identifying_key()]).leq(0));
        }
        for derivation in &candidate.derivations {
            model = model.with((*assignment - ys[derivation]).leq(0));
        }
    }
    // Activation variables are exact ORs of the assignments that use each
    // resource. This prevents an unreferenced zero-cost state/derivation from
    // appearing selected and keeps the reported objective identical to the
    // emitted bindings.
    for (state_key, state_variable) in &ps {
        let users: Expression = assignments
            .iter()
            .filter(|(_, candidate_index, _)| {
                cs[*candidate_index]
                    .configs
                    .iter()
                    .any(|cfg| cfg.identifying_key() == *state_key)
            })
            .map(|(_, _, assignment)| *assignment)
            .sum();
        model = model.with((*state_variable - users).leq(0));
    }
    for (derivation, derivation_variable) in &ys {
        let users: Expression = assignments
            .iter()
            .filter(|(_, candidate_index, _)| cs[*candidate_index].derivations.contains(derivation))
            .map(|(_, _, assignment)| *assignment)
            .sum();
        model = model.with((*derivation_variable - users).leq(0));
    }
    let solution = model
        .solve()
        .map_err(|e| ControllerError::PlannerError(format!("optimal workload MILP failed: {e}")))?;
    let mut assigned = vec![None; reqs.len()];
    for (requirement_index, candidate_index, variable) in assignments {
        if solution.value(variable) > 0.5 {
            if assigned[requirement_index]
                .replace(candidate_index)
                .is_some()
            {
                return Err(ControllerError::PlannerError(format!(
                    "MILP assigned requirement {} (instance {}) more than once",
                    reqs[requirement_index].id, requirement_index
                )));
            }
        }
    }
    let assigned_count = assigned.iter().flatten().count();
    if assigned_count != reqs.len() {
        return Err(ControllerError::PlannerError(format!(
            "MILP assigned {} of {} requirements",
            assigned_count,
            reqs.len()
        )));
    }
    let assignment = assigned
        .into_iter()
        .map(|candidate| candidate.expect("assignment count checked above"))
        .collect::<Vec<_>>();
    let selected = assignment
        .iter()
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    validate_assignment(reqs, cs, &selected, &assignment)?;
    Ok((selected, assignment))
}

fn validate_assignment(
    reqs: &[Requirement],
    cs: &[Candidate],
    selected: &[usize],
    assignment: &[usize],
) -> Result<(), ControllerError> {
    if assignment.len() != reqs.len() {
        return Err(ControllerError::PlannerError(format!(
            "assignment count {} does not match requirement count {}",
            assignment.len(),
            reqs.len()
        )));
    }
    let selected = selected.iter().copied().collect::<HashSet<_>>();
    for (requirement_index, candidate_index) in assignment.iter().copied().enumerate() {
        let Some(candidate) = cs.get(candidate_index) else {
            return Err(ControllerError::PlannerError(format!(
                "requirement {} references missing candidate index {}",
                reqs[requirement_index].id, candidate_index
            )));
        };
        if !candidate.accuracy_feasible
            || !candidate.requirement_indices.contains(&requirement_index)
        {
            return Err(ControllerError::PlannerError(format!(
                "candidate {} is incompatible with requirement {} (instance {})",
                candidate.id, reqs[requirement_index].id, requirement_index
            )));
        }
        if !selected.contains(&candidate_index) {
            return Err(ControllerError::PlannerError(format!(
                "candidate {} serves requirement {} but is not selected",
                candidate.id, reqs[requirement_index].id
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
fn select_greedy(
    reqs: &[Requirement],
    cs: &[Candidate],
    o: &WorkloadPlannerOptions,
) -> Result<(Vec<usize>, Vec<SelectionStep>), ControllerError> {
    let (selected, _, steps) = select_greedy_with_assignments(reqs, cs, &HashMap::new(), o)?;
    Ok((selected, steps))
}

#[cfg(test)]
fn select_optimal(
    reqs: &[Requirement],
    cs: &[Candidate],
    o: &WorkloadPlannerOptions,
) -> Result<Vec<usize>, ControllerError> {
    select_optimal_with_assignments(reqs, cs, &HashMap::new(), o).map(|(selected, _)| selected)
}

#[cfg(test)]
fn select_optimal_with_serving(
    reqs: &[Requirement],
    cs: &[Candidate],
    profiles: &HashMap<String, QueryServingProfile>,
    o: &WorkloadPlannerOptions,
) -> Result<(Vec<usize>, Vec<usize>), ControllerError> {
    select_optimal_with_assignments(reqs, cs, profiles, o)
}

pub fn optimize_sql_workload(
    states: &mut IndexMap<String, IntermediateAggConfig>,
    bindings: &mut IndexMap<String, Vec<(String, Option<u64>)>>,
    labels: &IndexMap<String, ComputedLabelConfig>,
    transitions: &IndexMap<String, StatefulTransitionConfig>,
    values: &IndexMap<String, DerivedValueConfig>,
    original_query_map: &HashMap<String, BTreeMap<String, Vec<String>>>,
    exact_query_ids: &HashSet<String>,
    query_serving_profiles: &HashMap<String, QueryServingProfile>,
    o: &WorkloadPlannerOptions,
) -> Result<Value, ControllerError> {
    let started = Instant::now();
    let reqs = recover_requirements(
        states,
        bindings,
        labels,
        transitions,
        values,
        original_query_map,
        exact_query_ids,
    );
    let unique_requirement_ids = reqs
        .iter()
        .map(|requirement| requirement.id.as_str())
        .collect::<HashSet<_>>();
    if unique_requirement_ids.len() != reqs.len() {
        return Err(ControllerError::PlannerError(
            "lowering produced duplicate stable requirement identities".into(),
        ));
    }
    let cs = build_candidates(&reqs, o);
    let candidate_generation_ms = started.elapsed().as_secs_f64() * 1000.0;
    let selection_started = Instant::now();
    let (selected, assignment, steps) = match o.mode {
        WorkloadPlannerMode::Greedy => {
            let (selected, assignment, steps) =
                select_greedy_with_assignments(&reqs, &cs, query_serving_profiles, o)?;
            (selected, assignment, Some(steps))
        }
        WorkloadPlannerMode::Optimal => {
            let (selected, assignment) =
                select_optimal_with_assignments(&reqs, &cs, query_serving_profiles, o)?;
            (selected, assignment, None)
        }
    };
    let selection_ms = selection_started.elapsed().as_secs_f64() * 1000.0;
    let selected_set: HashSet<_> = selected.iter().copied().collect();
    validate_assignment(&reqs, &cs, &selected, &assignment)?;
    states.clear();
    let mut new_bindings: IndexMap<String, Vec<(String, Option<u64>)>> =
        bindings.keys().map(|q| (q.clone(), Vec::new())).collect();
    for (requirement_index, r) in reqs.iter().enumerate() {
        let c = &cs[assignment[requirement_index]];
        for cfg in &c.configs {
            let k = cfg.identifying_key();
            states.entry(k.clone()).or_insert_with(|| cfg.clone());
            let b = new_bindings.get_mut(&r.query).unwrap();
            if !b.iter().any(|x| x.0 == k) {
                b.push((k, r.cleanup));
            }
        }
    }
    *bindings = new_bindings;
    let selected_der: BTreeSet<_> = selected
        .iter()
        .flat_map(|i| cs[*i].derivations.iter().cloned())
        .collect();
    let primitive_cost = selected_primitive_cost(&cs, &selected, o);
    let state = primitive_cost.state_cost;
    let maint = primitive_cost.maintenance_cost;
    let serving: f64 = reqs
        .iter()
        .enumerate()
        .map(|(requirement_index, requirement)| {
            requirement_candidate_serving_work(
                requirement,
                &cs[assignment[requirement_index]],
                query_serving_profiles,
                o,
            )
        })
        .sum();
    let derivc = primitive_cost.derivation_cost;
    let total = primitive_cost.scalar_score;
    let weighted_serving_cost = serving * o.weights.query_serving_cost_weight;
    let objective_breakdown = ObjectiveBreakdown {
        original_scalar_score: total,
        serving_work_units: serving,
        weighted_serving_cost,
        extended_scalar_score: total + weighted_serving_cost,
    };
    let assignment_reports: Vec<_> = reqs
        .iter()
        .enumerate()
        .map(|(requirement_index, requirement)| {
            let candidate = &cs[assignment[requirement_index]];
            let (executions, panes) =
                requirement_serving_inputs(requirement, query_serving_profiles, o);
            let serving_work_units = requirement_candidate_serving_work(
                requirement,
                candidate,
                query_serving_profiles,
                o,
            );
            AssignmentReport {
                requirement: requirement.id.clone(),
                requirement_index,
                candidate: candidate.id.clone(),
                representation: candidate
                    .configs
                    .iter()
                    .map(|config| config.aggregation_type.to_string())
                    .collect(),
                executions_per_cost_horizon: executions,
                estimated_panes_per_execution: panes,
                serving_work_units,
                weighted_serving_cost: serving_work_units * o.weights.query_serving_cost_weight,
            }
        })
        .collect();
    let reports: Vec<_> = cs
        .iter()
        .map(|c| CandidateReport {
            id: c.id.clone(),
            representations: c
                .configs
                .iter()
                .map(|x| x.aggregation_type.to_string())
                .collect(),
            coverage: c.covers.iter().cloned().collect(),
            coverage_instances: c.requirement_indices.iter().copied().collect(),
            derivations: c.derivations.iter().cloned().collect(),
            accuracy: c.accuracy.clone(),
            costs: c.fixed.clone(),
            approximate: c.approximate,
            exact_required: c.exact_required,
            accuracy_feasible: c.accuracy_feasible,
            dominated_by: c.dominated_by.clone(),
            physical_states: c
                .configs
                .iter()
                .map(|cfg| {
                    json!({
                        "key": cfg.identifying_key(),
                        "type": cfg.aggregation_type.to_string(),
                        "parameters": cfg.parameters,
                        "scalar_cost": physical_state_scalar(cfg, o),
                    })
                })
                .collect(),
        })
        .collect();
    Ok(
        json!({"mode":o.mode,"assignment_aware_frequency_weighted_serving_cost":true,"deprecated_experimental_flag_supplied":o.experimental_frequency_weighted_serving_cost,"estimates":o.estimates,"weights":o.weights,"cost_equations":{
        "scalar":"state_cost*w_state + maintenance_cost*w_maintenance + derivation_cost*w_derivation",
        "extended_scalar":"scalar + query_serving_cost_weight * sum(requirement_frequency * candidate_serving_work)",
        "state_cost": "sum unique physical states: outer_groups * (implementation-measured fixed wrapper + payload); CMS payload=width*depth*8; CMS+heap additionally includes heapsize*CmsHeapItem wrapper; HLL payload=2^precision one-byte dense registers; exact map payload=distinct_per_group*(KeyByLabelValues wrapper+f64); exact set payload=distinct_per_group*KeyByLabelValues wrapper",
        "maintenance_cost": "estimated_rows_per_window * sum(update_factor), where CMS update_factor=depth and other supported states=1",
        "derivation_cost": "number of distinct selected derivations * estimated_rows_per_window * derivation_fanout",
        "serving_cost": "analytical work units over query_cost_horizon_ms: executions * (physical-state pane retrievals + representation-specific merges for panes after the first + result extraction); top-k ordering is included, while representation-independent residual arithmetic is omitted because it does not affect candidate choice",
        "horizon_assumption":"estimated_rows_per_window is the number of ingested rows charged over the same query_cost_horizon_ms used to normalize query executions",
        "cms_accuracy":"epsilon=e/width (additive stream mass), delta=exp(-depth)","hll_accuracy":"RSE=1.04/sqrt(2^precision)"},
        "requirement_count":reqs.len(),"candidate_count":cs.len(),"accuracy_feasible_candidate_count":cs.iter().filter(|c|c.accuracy_feasible).count(),"optimizer_candidate_count":match o.mode { WorkloadPlannerMode::Optimal=>cs.iter().filter(|c|c.accuracy_feasible).count(), WorkloadPlannerMode::Greedy=>cs.iter().filter(|c|c.accuracy_feasible&&c.dominated_by.is_none()).count() },"dominance_survivor_count":cs.iter().filter(|c|c.accuracy_feasible&&c.dominated_by.is_none()).count(),"dominated_candidate_count":cs.iter().filter(|c|c.dominated_by.is_some()).count(),"candidate_generation_ms":candidate_generation_ms,"selection_ms":selection_ms,"planning_ms":started.elapsed().as_secs_f64()*1000.0,"derivation_unit_scalar_cost":derivation_raw_cost(o)*o.weights.derivation_cost_weight,"selected_candidate_ids":selected.iter().map(|i|cs[*i].id.clone()).collect::<Vec<_>>(),
        "selected_state_count":states.len(),"selected_derivations":selected_der,
        "exact_states_selected":states.values().filter(|c|!matches!(c.aggregation_type,AggregationType::CountMinSketch|AggregationType::CountMinSketchWithHeap|AggregationType::HLL)).count(),
        "approximate_states_selected":states.values().filter(|c|matches!(c.aggregation_type,AggregationType::CountMinSketch|AggregationType::CountMinSketchWithHeap|AggregationType::HLL)).count(),
        "requirements_sharing_selected_state_pct":100.0*reqs.iter().enumerate().filter(|(index,_)|cs[assignment[*index]].requirement_indices.len()>1).count() as f64/(reqs.len().max(1) as f64),
        "costs":CostBreakdown{state_cost:state,maintenance_cost:maint,derivation_cost:derivc,serving_cost:serving,scalar_score:total},"objectives":objective_breakdown,"assignments":assignment_reports,"query_serving_profiles":query_serving_profiles,"greedy_steps":steps,"requirements":reqs.iter().enumerate().map(|(index,r)|json!({"index":index,"id":r.id,"query":r.query,"original_queries":r.original_queries,"family":format!("{:?}",r.family),"derivations":r.derivations})).collect::<Vec<_>>(),"candidates":reports,
        "selected_candidate_set_consistent":selected_set.len()==selected.len()}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use promql_utilities::data_model::KeyByLabelNames;
    fn options() -> WorkloadPlannerOptions {
        WorkloadPlannerOptions {
            max_cms_additive_error: Some(0.003),
            max_cms_failure_probability: Some(0.05),
            max_hll_relative_std_error: Some(0.01),
            ..Default::default()
        }
    }
    fn cfg(t: AggregationType, sub: &str) -> IntermediateAggConfig {
        IntermediateAggConfig {
            aggregation_type: t,
            aggregation_sub_type: sub.into(),
            window_type: asap_types::enums::WindowType::Tumbling,
            window_size_ms: 60_000,
            slide_interval_ms: 60_000,
            offset_ms: 0,
            spatial_filter: "collector = 'x'".into(),
            metric: "bgp".into(),
            table_name: Some("bgp".into()),
            value_column: None,
            parameters: HashMap::from([("width".into(), json!(1024)), ("depth".into(), json!(3))]),
            rollup_labels: KeyByLabelNames::empty(),
            grouping_labels: KeyByLabelNames::empty(),
            aggregated_labels: KeyByLabelNames::new(vec!["prefix".into()]),
        }
    }
    fn req(id: &str, q: &str) -> Requirement {
        let c = cfg(AggregationType::CountMinSketch, "count");
        Requirement {
            id: id.into(),
            query: q.into(),
            original_queries: BTreeMap::new(),
            cleanup: None,
            family: Family::Count,
            derivations: BTreeSet::new(),
            base: c,
            exact_required: false,
        }
    }
    #[test]
    fn identical_requirements_share_every_parameterized_candidate() {
        let r = vec![req("r1", "q1"), req("r2", "q2")];
        let c = build_candidates(&r, &options());
        assert_eq!(c.len(), 15); // one exact + fourteen feasible CMS width/depth pairs
        assert!(c.iter().all(|x| x.covers.len() == 2));
        assert_eq!(c.iter().filter(|x| x.dominated_by.is_none()).count(), 1);
    }

    fn exact_origin_set(metric: &str, table: &str, value: &str) -> IntermediateAggConfig {
        let mut c = cfg(AggregationType::SetAggregator, "");
        c.metric = metric.into();
        c.table_name = Some(table.into());
        c.value_column = Some(value.into());
        c.grouping_labels = KeyByLabelNames::new(vec!["prefix".into()]);
        c.aggregated_labels = KeyByLabelNames::new(vec!["computed_token_select_as_path".into()]);
        c.parameters.clear();
        c
    }

    fn origin_value_streams() -> IndexMap<String, DerivedValueConfig> {
        IndexMap::from([(
            "derived_value_computed_token_select_as_path_bgp".into(),
            DerivedValueConfig {
                metric_name: "derived_value_computed_token_select_as_path_bgp".into(),
                source_column: "computed_token_select_as_path".into(),
                kind: DerivedValueKind::Numeric,
            },
        )])
    }

    #[test]
    fn exact_set_cardinality_and_members_share_one_physical_state() {
        let derived = exact_origin_set(
            "derived_value_computed_token_select_as_path_bgp",
            "derived_value_computed_token_select_as_path_bgp",
            "computed_token_select_as_path",
        );
        let base = exact_origin_set("bgp", "bgp", "__event_count__");
        let derived_key = derived.identifying_key();
        let base_key = base.identifying_key();
        let mut states = IndexMap::from([(derived_key.clone(), derived), (base_key.clone(), base)]);
        let mut bindings = IndexMap::from([
            ("cardinality-role".into(), vec![(derived_key, None)]),
            ("members-role".into(), vec![(base_key, None)]),
        ]);
        let mut opts = options();
        opts.max_hll_relative_std_error = None;
        optimize_sql_workload(
            &mut states,
            &mut bindings,
            &IndexMap::new(),
            &IndexMap::new(),
            &origin_value_streams(),
            &HashMap::new(),
            &HashSet::new(),
            &HashMap::new(),
            &opts,
        )
        .unwrap();
        assert_eq!(states.len(), 1);
        assert_eq!(bindings["cardinality-role"], bindings["members-role"]);
        let shared = states.values().next().unwrap();
        assert_eq!(shared.metric, "bgp");
        assert_eq!(shared.aggregation_type, AggregationType::SetAggregator);
    }

    #[test]
    fn exact_sets_with_real_physical_differences_do_not_merge() {
        let values = origin_value_streams();
        let mut canonical = exact_origin_set(
            "derived_value_computed_token_select_as_path_bgp",
            "derived_value_computed_token_select_as_path_bgp",
            "computed_token_select_as_path",
        );
        assert!(canonicalize_redundant_exact_set_source(
            &mut canonical,
            &values
        ));
        let mut variants = Vec::new();
        let mut filter = canonical.clone();
        filter.spatial_filter = "collector = 'y'".into();
        variants.push(filter);
        let mut grouping = canonical.clone();
        grouping.grouping_labels = KeyByLabelNames::new(vec!["peer_asn".into()]);
        variants.push(grouping);
        let mut window = canonical.clone();
        window.window_size_ms *= 2;
        variants.push(window);
        let mut member = canonical.clone();
        member.aggregated_labels = KeyByLabelNames::new(vec!["peer_asn".into()]);
        variants.push(member);
        for variant in variants {
            assert_ne!(canonical.identifying_key(), variant.identifying_key());
        }
    }
    #[test]
    fn cms_contract_is_additive_not_relative() {
        let c = cfg(AggregationType::CountMinSketch, "count");
        match accuracy(&c) {
            AccuracyContract::CmsAdditiveStream { epsilon, delta } => {
                assert!((epsilon - std::f64::consts::E / 1024.0).abs() < 1e-12);
                assert!((delta - (-3.0f64).exp()).abs() < 1e-12)
            }
            _ => panic!(),
        }
    }
    #[test]
    fn exact_solver_never_costs_more_than_greedy() {
        let r = vec![req("r1", "q1"), req("r2", "q2")];
        let o = options();
        let c = build_candidates(&r, &o);
        let (g, _) = select_greedy(&r, &c, &o).unwrap();
        let z = select_optimal(&r, &c, &o).unwrap();
        let gc = selected_primitive_cost(&c, &g, &o).scalar_score;
        let zc = selected_primitive_cost(&c, &z, &o).scalar_score;
        assert!(zc <= gc + 1e-9)
    }

    #[test]
    fn optimal_solver_admits_accuracy_feasible_dominance_marked_candidates() {
        let o = options();
        let r = vec![req("r1", "q1")];
        let mut c = manual_candidate(
            "dominance-marked",
            vec![exact_keyed(
                cfg(AggregationType::CountMinSketch, "count"),
                "count",
            )],
            &["r1"],
            &[],
            &o,
        );
        c.dominated_by = Some("reported-dominator".into());
        let selected = select_optimal(&r, &[c], &o).unwrap();
        assert_eq!(selected, vec![0]);
    }
    #[test]
    fn accuracy_filter_can_remove_cms() {
        let r = vec![req("r1", "q1")];
        let mut o = options();
        o.max_cms_additive_error = Some(0.001);
        let c = build_candidates(&r, &o);
        assert!(c
            .iter()
            .filter(|c| c.approximate)
            .all(|c| match c.accuracy {
                AccuracyContract::CmsAdditiveStream { epsilon, .. } => epsilon <= 0.001,
                _ => false,
            }));
    }

    fn manual_candidate(
        id: &str,
        configs: Vec<IntermediateAggConfig>,
        covers: &[&str],
        derivations: &[&str],
        o: &WorkloadPlannerOptions,
    ) -> Candidate {
        Candidate {
            id: id.into(),
            fixed: candidate_cost(&configs, covers.len(), o),
            configs,
            covers: covers.iter().map(|x| (*x).into()).collect(),
            requirement_indices: (0..covers.len()).collect(),
            derivations: derivations.iter().map(|x| (*x).into()).collect(),
            accuracy: AccuracyContract::Exact,
            approximate: false,
            exact_required: false,
            accuracy_feasible: true,
            dominated_by: None,
        }
    }

    #[test]
    fn shared_derivation_is_charged_once() {
        let o = options();
        let c1 = manual_candidate(
            "c1",
            vec![exact_keyed(
                cfg(AggregationType::CountMinSketch, "count"),
                "count",
            )],
            &["r1"],
            &["label:origin_as"],
            &o,
        );
        let mut c2cfg = exact_keyed(cfg(AggregationType::CountMinSketch, "count"), "count");
        c2cfg.metric = "other".into();
        let c2 = manual_candidate("c2", vec![c2cfg], &["r2"], &["label:origin_as"], &o);
        let cost = selected_primitive_cost(&[c1, c2], &[0, 1], &o);
        assert_eq!(cost.derivation_cost, derivation_raw_cost(&o));
    }

    #[test]
    fn shared_delta_state_is_charged_once() {
        let o = options();
        let count = cms(
            cfg(AggregationType::CountMinSketch, "count"),
            "count",
            1024,
            3,
        );
        let sum = cms(
            cfg(AggregationType::CountMinSketch, "count"),
            "sum",
            1024,
            3,
        );
        let shared = delta_for(&count);
        let c1 = manual_candidate("c1", vec![shared.clone(), count], &["r1"], &[], &o);
        let c2 = manual_candidate("c2", vec![shared.clone(), sum], &["r2"], &[], &o);
        let cost = selected_primitive_cost(&[c1, c2], &[0, 1], &o);
        let expected = physical_state_scalar(&shared, &o)
            + physical_state_scalar(
                &cms(
                    cfg(AggregationType::CountMinSketch, "count"),
                    "count",
                    1024,
                    3,
                ),
                &o,
            )
            + physical_state_scalar(
                &cms(
                    cfg(AggregationType::CountMinSketch, "count"),
                    "sum",
                    1024,
                    3,
                ),
                &o,
            );
        assert!((cost.scalar_score - expected).abs() < 1e-9);
    }

    #[test]
    fn one_candidate_covering_two_requirements_is_charged_once() {
        let o = options();
        let c = manual_candidate(
            "shared",
            vec![exact_keyed(
                cfg(AggregationType::CountMinSketch, "count"),
                "count",
            )],
            &["r1", "r2"],
            &[],
            &o,
        );
        let cost = selected_primitive_cost(&[c.clone()], &[0], &o);
        assert!((cost.scalar_score - physical_state_scalar(&c.configs[0], &o)).abs() < 1e-9);
    }

    #[test]
    fn marginal_cost_drops_after_dependencies_activate() {
        let o = options();
        let state = exact_keyed(cfg(AggregationType::CountMinSketch, "count"), "count");
        let c = manual_candidate("c", vec![state.clone()], &["r1"], &["label:origin_as"], &o);
        let cold = marginal_primitive_cost(&c, &BTreeSet::new(), &BTreeSet::new(), &o);
        let hot = marginal_primitive_cost(
            &c,
            &BTreeSet::from([state.identifying_key()]),
            &BTreeSet::from(["label:origin_as".into()]),
            &o,
        );
        assert!(cold > 0.0);
        assert_eq!(hot, 0.0);
    }

    #[test]
    fn greedy_and_milp_use_same_primitive_objective_and_print_example() {
        let o = options();
        let r = vec![req("r1", "q1"), req("r2", "q2")];
        let c = build_candidates(&r, &o);
        let (g, steps) = select_greedy(&r, &c, &o).unwrap();
        let z = select_optimal(&r, &c, &o).unwrap();
        let gc = selected_primitive_cost(&c, &g, &o);
        let zc = selected_primitive_cost(&c, &z, &o);
        println!(
            "requirements: r1, r2; shared candidates: {}",
            c.iter().filter(|x| x.covers.len() == 2).count()
        );
        println!(
            "greedy choices: {:?}; optimal choices: {:?}",
            steps.iter().map(|s| &s.candidate).collect::<Vec<_>>(),
            z.iter().map(|i| &c[*i].id).collect::<Vec<_>>()
        );
        println!(
            "greedy primitive objective={}; optimal primitive objective={}",
            gc.scalar_score, zc.scalar_score
        );
        assert!((gc.scalar_score - zc.scalar_score).abs() < 1e-9);
    }

    fn selected_primary<'a>(c: &'a [Candidate], selected: &[usize]) -> &'a IntermediateAggConfig {
        c[selected[0]]
            .configs
            .iter()
            .find(|x| x.aggregation_type != AggregationType::DeltaSetAggregator)
            .unwrap()
    }

    #[test]
    fn cms_size_is_selected_by_accuracy_constraint_and_cost() {
        let r = vec![req("r1", "q1")];
        let mut loose = options();
        loose.estimates.estimated_distinct_values_per_group = 1_000_000.0;
        let candidates = build_candidates(&r, &loose);
        let chosen = select_optimal(&r, &candidates, &loose).unwrap();
        let cfg = selected_primary(&candidates, &chosen);
        assert_eq!(cfg.aggregation_type, AggregationType::CountMinSketch);
        assert_eq!(num(cfg, "width", 0), 1024);
        assert_eq!(num(cfg, "depth", 0), 3);
        println!(
            "CMS epsilon<=0.003/delta<=0.05 selects width=1024 depth=3; {} generated, {} dominated",
            candidates.len(),
            candidates
                .iter()
                .filter(|c| c.dominated_by.is_some())
                .count()
        );

        let mut tight = loose.clone();
        tight.max_cms_additive_error = Some(0.0003);
        let candidates = build_candidates(&r, &tight);
        let chosen = select_optimal(&r, &candidates, &tight).unwrap();
        let cfg = selected_primary(&candidates, &chosen);
        assert_eq!(num(cfg, "width", 0), 16384);
        assert_eq!(num(cfg, "depth", 0), 3);
        println!("CMS epsilon<=0.0003 selects width=16384 depth=3");
    }

    #[test]
    fn topk_heap_candidates_do_not_materialize_an_exact_delta_key_set() {
        let mut requirement = req("topk", "q_topk");
        requirement.family = Family::TopK;
        let candidates = build_candidates(&[requirement], &options());
        assert!(!candidates.is_empty());
        assert!(candidates
            .iter()
            .filter(|candidate| candidate.approximate)
            .all(|candidate| {
                candidate.configs.len() == 1
                    && candidate.configs[0].aggregation_type
                        == AggregationType::CountMinSketchWithHeap
            }));
        assert!(candidates.iter().any(|candidate| {
            !candidate.approximate
                && candidate.configs.len() == 1
                && candidate.configs[0].aggregation_type == AggregationType::MultipleSum
        }));
    }

    #[test]
    fn topk_candidates_honor_explicit_sketch_dimension_floors() {
        let mut requirement = req("topk", "q_topk");
        requirement.family = Family::TopK;
        requirement
            .base
            .parameters
            .insert("width".into(), json!(4096));
        requirement.base.parameters.insert("depth".into(), json!(5));

        let candidates = build_candidates(&[requirement], &options());
        assert!(!candidates.is_empty());
        assert!(candidates
            .iter()
            .filter(|candidate| candidate.approximate)
            .all(|candidate| {
                let config = &candidate.configs[0];
                num(config, "width", 0) >= 4096 && num(config, "depth", 0) >= 5
            }));
    }

    #[test]
    fn exact_topk_rejects_sketch_candidates_and_selects_exact_map() {
        let mut requirement = req("topk", "q_topk");
        requirement.family = Family::TopK;
        requirement.exact_required = true;
        requirement
            .base
            .parameters
            .insert("count_events".into(), json!(true));

        let candidates = build_candidates(&[requirement], &options());
        assert!(candidates
            .iter()
            .filter(|candidate| candidate.approximate)
            .all(|candidate| !candidate.accuracy_feasible));
        let exact = candidates
            .iter()
            .find(|candidate| candidate.accuracy_feasible)
            .expect("exact top-k candidate");
        assert_eq!(exact.configs.len(), 1);
        assert_eq!(
            exact.configs[0].aggregation_type,
            AggregationType::MultipleSum
        );
        assert_eq!(exact.configs[0].aggregation_sub_type, "count");
    }

    #[test]
    fn oversized_exact_topk_has_no_local_candidate() {
        let mut requirement = req("topk", "q_topk");
        requirement.family = Family::TopK;
        requirement.exact_required = true;
        requirement.cleanup = Some(60);
        requirement
            .base
            .parameters
            .insert("count_events".into(), json!(true));
        let mut opts = options();
        opts.max_local_exact_set_state_bytes = Some(1.0);

        let candidates = build_candidates(&[requirement], &opts);
        assert!(candidates.iter().all(|candidate| {
            candidate.configs[0].aggregation_type != AggregationType::MultipleSum
        }));
        assert!(candidates
            .iter()
            .filter(|candidate| candidate.approximate)
            .all(|candidate| !candidate.accuracy_feasible));
    }

    #[test]
    fn ungrouped_logical_topk_is_charged_as_one_full_exact_map() {
        let mut topk = cfg(AggregationType::CountMinSketchWithHeap, "topk");
        topk.parameters.insert("count_events".into(), json!(true));
        let mut opts = options();
        opts.estimates.estimated_groups = 10.0;
        opts.estimates.estimated_distinct_values_per_group = 100.0;
        opts.weights.multiple_sum_fixed_bytes = 48.0;
        opts.weights.exact_map_entry_bytes = 32.0;

        let bytes = estimated_retained_local_exact_bytes(&topk, Some(2), &opts)
            .expect("top-k exact map estimate");
        assert_eq!(bytes, (48.0 + 100.0 * 32.0) * 2.0);
    }

    #[test]
    fn outer_grouped_logical_topk_charges_one_exact_map_per_group() {
        let mut topk = cfg(AggregationType::CountMinSketchWithHeap, "topk");
        topk.parameters.insert("count_events".into(), json!(true));
        topk.grouping_labels = KeyByLabelNames::new(vec!["collector".into()]);
        let mut opts = options();
        opts.estimates.estimated_groups = 10.0;
        opts.estimates.estimated_distinct_values_per_group = 100.0;
        opts.weights.multiple_sum_fixed_bytes = 48.0;
        opts.weights.exact_map_entry_bytes = 32.0;

        let bytes = estimated_retained_local_exact_bytes(&topk, Some(2), &opts)
            .expect("grouped top-k exact map estimate");
        assert_eq!(bytes, 10.0 * (48.0 + 100.0 * 32.0) * 2.0);
    }

    #[test]
    fn hll_precision_is_selected_by_rse_constraint_and_cost() {
        let mut base = cfg(AggregationType::SetAggregator, "");
        base.parameters.clear();
        let r = vec![Requirement {
            id: "r1".into(),
            query: "q1".into(),
            original_queries: BTreeMap::new(),
            cleanup: None,
            family: Family::Cardinality,
            derivations: BTreeSet::new(),
            base,
            exact_required: false,
        }];
        let mut one = options();
        one.estimates.estimated_distinct_values_per_group = 1_000_000.0;
        let candidates = build_candidates(&r, &one);
        let chosen = select_optimal(&r, &candidates, &one).unwrap();
        let cfg = selected_primary(&candidates, &chosen);
        assert_eq!(cfg.aggregation_type, AggregationType::HLL);
        assert_eq!(num(cfg, "precision", 0), 14);

        one.max_hll_relative_std_error = Some(0.005);
        let candidates = build_candidates(&r, &one);
        let chosen = select_optimal(&r, &candidates, &one).unwrap();
        let cfg = selected_primary(&candidates, &chosen);
        assert_eq!(num(cfg, "precision", 0), 16);
        println!("HLL RSE<=1% selects p=14; RSE<=0.5% selects p=16");
    }

    #[test]
    fn exact_state_can_dominate_sketch_when_cheaper() {
        let r = vec![req("r1", "q1")];
        let o = options();
        let candidates = build_candidates(&r, &o);
        let chosen = select_optimal(&r, &candidates, &o).unwrap();
        assert_eq!(
            selected_primary(&candidates, &chosen).aggregation_type,
            AggregationType::MultipleSum
        );
    }

    #[test]
    fn exact_keyed_count_preserves_runtime_inner_key_layout() {
        let mut base = cfg(AggregationType::CountMinSketch, "count");
        base.aggregated_labels = KeyByLabelNames::new(vec!["operation".into()]);
        base.grouping_labels = KeyByLabelNames::empty();
        let exact = exact_keyed(base, "count");
        assert_eq!(exact.aggregation_type, AggregationType::MultipleSum);
        assert_eq!(exact.aggregated_labels.labels, vec!["operation"]);
        assert!(exact.grouping_labels.labels.is_empty());
    }

    fn cardinality_requirement() -> Requirement {
        let mut base = cfg(AggregationType::SetAggregator, "");
        base.parameters.clear();
        Requirement {
            id: "r-cardinality".into(),
            query: "q-cardinality".into(),
            original_queries: BTreeMap::new(),
            cleanup: None,
            family: Family::Cardinality,
            derivations: BTreeSet::from(["label:origin_as".into()]),
            base,
            exact_required: false,
        }
    }

    #[test]
    fn zero_serving_weight_preserves_resource_only_plan_across_frequencies() {
        let requirement = cardinality_requirement();
        let mut low = options();
        low.mode = WorkloadPlannerMode::Optimal;
        low.estimates.estimated_groups = 1.0;
        low.estimates.estimated_distinct_values_per_group = 1_000.0;
        low.estimates.query_frequency = 0.25;
        low.weights.query_serving_cost_weight = 0.0;
        let low_candidates = build_candidates(std::slice::from_ref(&requirement), &low);
        let low_plan =
            select_optimal(std::slice::from_ref(&requirement), &low_candidates, &low).unwrap();

        let mut high = low.clone();
        high.estimates.query_frequency = 16.0;
        let high_candidates = build_candidates(std::slice::from_ref(&requirement), &high);
        let high_plan =
            select_optimal(std::slice::from_ref(&requirement), &high_candidates, &high).unwrap();
        assert_eq!(
            selected_primary(&low_candidates, &low_plan).aggregation_type,
            selected_primary(&high_candidates, &high_plan).aggregation_type
        );
    }

    #[test]
    fn frequency_weighted_serving_cost_can_change_the_known_optimum() {
        let requirement = cardinality_requirement();
        let profiles = HashMap::new();
        let mut low = options();
        low.mode = WorkloadPlannerMode::Optimal;
        low.estimates.estimated_groups = 1.0;
        low.estimates.estimated_distinct_values_per_group = 1_000.0;
        low.estimates.query_frequency = 0.25;
        // One query work unit is charged like 100 maintenance updates. This
        // intentionally uncalibrated synthetic weight makes the hand-checkable
        // crossover visible without claiming a latency model.
        low.weights.query_serving_cost_weight = 0.0001;
        let low_candidates = build_candidates(std::slice::from_ref(&requirement), &low);
        let (low_plan, low_assignment) = select_optimal_with_serving(
            std::slice::from_ref(&requirement),
            &low_candidates,
            &profiles,
            &low,
        )
        .unwrap();
        assert_eq!(low_assignment.len(), 1);
        assert_eq!(
            selected_primary(&low_candidates, &low_plan).aggregation_type,
            AggregationType::HLL
        );

        let mut high = low.clone();
        high.estimates.query_frequency = 16.0;
        let high_candidates = build_candidates(std::slice::from_ref(&requirement), &high);
        let (high_plan, high_assignment) = select_optimal_with_serving(
            std::slice::from_ref(&requirement),
            &high_candidates,
            &profiles,
            &high,
        )
        .unwrap();
        assert_eq!(high_assignment.len(), 1);
        assert_eq!(
            selected_primary(&high_candidates, &high_plan).aggregation_type,
            AggregationType::SetAggregator
        );
    }

    #[test]
    fn production_milp_assigns_each_requirement_once_and_activates_candidate() {
        let requirements = vec![req("r1", "q1"), req("r2", "q2")];
        let mut opts = options();
        opts.mode = WorkloadPlannerMode::Optimal;
        opts.weights.query_serving_cost_weight = 1e-6;
        let candidates = build_candidates(&requirements, &opts);
        let (selected, assignments) =
            select_optimal_with_serving(&requirements, &candidates, &HashMap::new(), &opts)
                .unwrap();
        assert_eq!(assignments.len(), requirements.len());
        let selected: HashSet<_> = selected.into_iter().collect();
        assert!(assignments
            .iter()
            .all(|candidate_index| selected.contains(candidate_index)));
        for (requirement_index, requirement) in requirements.iter().enumerate() {
            assert!(candidates[assignments[requirement_index]]
                .covers
                .contains(&requirement.id));
        }
    }

    #[test]
    fn production_milp_distinguishes_duplicate_requirement_ids() {
        let requirements = vec![req("duplicate", "q1"), req("duplicate", "q2")];
        let mut opts = options();
        opts.mode = WorkloadPlannerMode::Optimal;
        opts.weights.query_serving_cost_weight = 1e-6;
        let candidates = build_candidates(&requirements, &opts);
        let (selected, assignments) =
            select_optimal_with_serving(&requirements, &candidates, &HashMap::new(), &opts)
                .unwrap();
        assert_eq!(assignments.len(), 2);
        assert!(assignments
            .iter()
            .all(|candidate_index| selected.contains(candidate_index)));
        assert!(candidates[assignments[0]].requirement_indices.contains(&0));
        assert!(candidates[assignments[1]].requirement_indices.contains(&1));
    }

    #[test]
    fn production_report_matches_selected_assignment_and_resource_costs() {
        let state = cfg(AggregationType::CountMinSketch, "count");
        let state_key = state.identifying_key();
        let mut states = IndexMap::from([(state_key.clone(), state)]);
        let mut bindings = IndexMap::from([("q1".into(), vec![(state_key, None)])]);
        let mut opts = options();
        opts.mode = WorkloadPlannerMode::Optimal;
        opts.weights.query_serving_cost_weight = 1e-6;
        let report = optimize_sql_workload(
            &mut states,
            &mut bindings,
            &IndexMap::new(),
            &IndexMap::new(),
            &IndexMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            &HashMap::new(),
            &opts,
        )
        .unwrap();
        let assignment = &report["assignments"][0];
        let candidate = assignment["candidate"].as_str().unwrap();
        assert!(report["selected_candidate_ids"]
            .as_array()
            .unwrap()
            .iter()
            .any(|selected| selected.as_str() == Some(candidate)));
        assert_eq!(
            report["selected_state_count"].as_u64().unwrap(),
            states.len() as u64
        );
        let original = report["objectives"]["original_scalar_score"]
            .as_f64()
            .unwrap();
        let serving = report["objectives"]["serving_work_units"].as_f64().unwrap();
        let weighted = report["objectives"]["weighted_serving_cost"]
            .as_f64()
            .unwrap();
        let extended = report["objectives"]["extended_scalar_score"]
            .as_f64()
            .unwrap();
        assert!((weighted - serving * opts.weights.query_serving_cost_weight).abs() < 1e-9);
        assert!((extended - (original + weighted)).abs() < 1e-9);
    }

    #[test]
    fn serving_work_accounts_for_frequency_panes_and_representation() {
        let requirement = cardinality_requirement();
        let mut opts = options();
        opts.estimates.estimated_groups = 1.0;
        opts.estimates.estimated_distinct_values_per_group = 1_000.0;
        let candidates = build_candidates(std::slice::from_ref(&requirement), &opts);
        let exact = candidates
            .iter()
            .find(|candidate| {
                candidate.accuracy_feasible
                    && candidate.configs[0].aggregation_type == AggregationType::SetAggregator
            })
            .unwrap();
        let hll = candidates
            .iter()
            .find(|candidate| {
                candidate.accuracy_feasible
                    && candidate.configs[0].aggregation_type == AggregationType::HLL
                    && num(&candidate.configs[0], "precision", 0) == 14
            })
            .unwrap();
        let exact_one = one_execution_serving_work(&requirement, exact, 1, &opts);
        let exact_four = one_execution_serving_work(&requirement, exact, 4, &opts);
        let hll_one = one_execution_serving_work(&requirement, hll, 1, &opts);
        assert!(exact_four > exact_one);
        assert!(hll_one > exact_one);
        opts.estimates.query_frequency = 4.0;
        assert_eq!(
            requirement_candidate_serving_work(&requirement, exact, &HashMap::new(), &opts,),
            4.0 * exact_one
        );
    }

    #[test]
    fn greedy_frequency_weighting_changes_choice_and_returns_valid_assignment() {
        let requirement = cardinality_requirement();
        let profiles = HashMap::new();
        let mut low = options();
        low.mode = WorkloadPlannerMode::Greedy;
        low.estimates.estimated_groups = 1.0;
        low.estimates.estimated_distinct_values_per_group = 1_000.0;
        low.estimates.query_frequency = 0.25;
        low.weights.query_serving_cost_weight = 0.0001;
        let low_candidates = build_candidates(std::slice::from_ref(&requirement), &low);
        let (low_selected, low_assignment, _) = select_greedy_with_assignments(
            std::slice::from_ref(&requirement),
            &low_candidates,
            &profiles,
            &low,
        )
        .unwrap();
        validate_assignment(
            std::slice::from_ref(&requirement),
            &low_candidates,
            &low_selected,
            &low_assignment,
        )
        .unwrap();
        assert_eq!(
            low_candidates[low_assignment[0]].configs[0].aggregation_type,
            AggregationType::HLL
        );

        let mut high = low.clone();
        high.estimates.query_frequency = 16.0;
        let high_candidates = build_candidates(std::slice::from_ref(&requirement), &high);
        let (high_selected, high_assignment, _) = select_greedy_with_assignments(
            std::slice::from_ref(&requirement),
            &high_candidates,
            &profiles,
            &high,
        )
        .unwrap();
        validate_assignment(
            std::slice::from_ref(&requirement),
            &high_candidates,
            &high_selected,
            &high_assignment,
        )
        .unwrap();
        assert_eq!(
            high_candidates[high_assignment[0]].configs[0].aggregation_type,
            AggregationType::SetAggregator
        );
    }
}
