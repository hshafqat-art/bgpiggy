use std::collections::{BTreeMap, HashMap};

use asap_types::aggregation_config::AggregationConfig;

use super::accuracy_model::{meets_error_bound, meets_failure_bound};
use super::candidate_gen::{enumerate_candidates, CandidateConfig};
use super::cost_model::{AtomicCosts, CostWeights};
use super::resource_model::{estimate_instance_bytes, estimate_update_operations};
use super::solution::{AQEAssignment, OptimizerSolution, QueryMethod, AQE};

#[derive(Debug, Clone, Copy)]
pub struct SharingGreedyOptions {
    pub arrival_rate_hz: f64,
    /// Estimated number of simultaneously maintained grouping-key values.
    /// This can be measured from a representative ingest or supplied from
    /// ClickHouse cardinalities.
    pub subpopulation_count: f64,
    /// Maximum planner-estimated relative/rank error. `None` disables the
    /// analytical accuracy filter.
    pub max_error: Option<f64>,
    /// Maximum probability that a probabilistic error bound is violated.
    pub max_failure_probability: Option<f64>,
    pub costs: AtomicCosts,
    pub weights: CostWeights,
}

impl Default for SharingGreedyOptions {
    fn default() -> Self {
        Self {
            arrival_rate_hz: 1.0,
            subpopulation_count: 1.0,
            max_error: None,
            max_failure_probability: None,
            costs: AtomicCosts::default(),
            weights: CostWeights::default(),
        }
    }
}

#[derive(Clone)]
struct Facility {
    config: AggregationConfig,
    /// An identical physical config can be generated for several AQEs, but
    /// each AQE may read a different number of windows.
    uses: Vec<(usize, CandidateConfig)>,
}

fn config_key(config: &AggregationConfig) -> String {
    let mut params: Vec<_> = config
        .parameters
        .iter()
        .map(|(k, v)| (k.clone(), v.to_string()))
        .collect();
    params.sort();
    format!(
        "{}|{}|{:?}|{}|{}|{}|{}|{}|{:?}|{:?}|{:?}|{:?}",
        config.aggregation_type,
        config.aggregation_sub_type,
        config.window_type,
        config.window_size_ms,
        config.slide_interval_ms,
        config.offset_ms,
        config.spatial_filter_normalized,
        config.metric,
        config.table_name,
        config.value_column,
        params,
        (
            &config.grouping_labels.labels,
            &config.aggregated_labels.labels,
            &config.rollup_labels.labels
        )
    )
}

fn concurrent_instances(config: &AggregationConfig) -> f64 {
    match config.window_type {
        asap_types::enums::WindowType::Tumbling => 1.0,
        asap_types::enums::WindowType::Sliding => {
            (config.window_size_ms as f64 / config.slide_interval_ms.max(1) as f64).ceil()
        }
    }
}

fn deployment_cost(config: &AggregationConfig, opts: &SharingGreedyOptions) -> f64 {
    let instances = concurrent_instances(config);
    let populations = opts.subpopulation_count.max(1.0);
    let memory = populations * instances * estimate_instance_bytes(config);
    let cpu = opts.arrival_rate_hz
        * populations
        * instances
        * estimate_update_operations(config)
        * opts.costs.insert_cpu_secs;
    opts.weights.ingest_mem * memory + opts.weights.ingest_cpu * cpu
}

fn service_cost_rate(aqe: &AQE, candidate: &CandidateConfig, opts: &SharingGreedyOptions) -> f64 {
    let Some(config) = candidate.config.as_ref() else {
        return aqe.query_frequency_hz * opts.costs.exact_query_cpu_secs * opts.weights.query_cpu;
    };
    let instances = match candidate.query_method {
        QueryMethod::Direct => 1.0,
        QueryMethod::Merge { num_windows } => num_windows as f64,
        QueryMethod::Subtract => 2.0,
        QueryMethod::Exact => 0.0,
    };
    let cpu_ops = match candidate.query_method {
        QueryMethod::Direct => opts.costs.query_cpu_secs,
        QueryMethod::Merge { num_windows } => {
            num_windows.saturating_sub(1) as f64 * opts.costs.merge_cpu_secs
                + opts.costs.query_cpu_secs
        }
        QueryMethod::Subtract => {
            opts.costs.merge_cpu_secs + opts.costs.subtract_cpu_secs + opts.costs.query_cpu_secs
        }
        QueryMethod::Exact => opts.costs.exact_query_cpu_secs,
    };
    let populations = opts.subpopulation_count.max(1.0);
    aqe.query_frequency_hz
        * (opts.weights.query_cpu * cpu_ops
            + opts.weights.query_mem * populations * instances * estimate_instance_bytes(config))
}

/// Sharing-aware facility-style greedy selection.
///
/// Start with every AQE on exact fallback. At each iteration install the
/// physical configuration with the largest positive marginal saving after
/// charging its deployment cost once. All AQEs for which that shared config
/// lowers serving cost are rebound. Recompute benefits and repeat.
pub fn sharing_greedy_assign(
    aqes: Vec<AQE>,
    scrape_interval_ms: u64,
    options: &SharingGreedyOptions,
) -> OptimizerSolution {
    let mut facilities: BTreeMap<String, Facility> = BTreeMap::new();
    for (aqe_idx, aqe) in aqes.iter().enumerate() {
        for candidate in enumerate_candidates(aqe, scrape_interval_ms) {
            let Some(config) = candidate.config.as_ref() else {
                continue;
            };
            if options
                .max_error
                .is_some_and(|bound| !meets_error_bound(config, bound))
            {
                continue;
            }
            if options
                .max_failure_probability
                .is_some_and(|bound| !meets_failure_bound(config, bound))
            {
                continue;
            }
            let key = config_key(config);
            facilities
                .entry(key)
                .or_insert_with(|| Facility {
                    config: config.clone(),
                    uses: Vec::new(),
                })
                .uses
                .push((aqe_idx, candidate));
        }
    }

    let exact = CandidateConfig {
        config: None,
        query_method: QueryMethod::Exact,
        n_windows: 0,
    };
    let mut current_cost: Vec<f64> = aqes
        .iter()
        .map(|aqe| service_cost_rate(aqe, &exact, options))
        .collect();
    let mut chosen: Vec<Option<(u64, CandidateConfig)>> = vec![None; aqes.len()];
    let mut deployed = HashMap::new();
    let mut ingest_total = 0.0;
    let mut next_id = 1_u64;

    while !facilities.is_empty() {
        let mut best: Option<(String, f64)> = None;
        for (key, facility) in &facilities {
            let savings: f64 = facility
                .uses
                .iter()
                .map(|(idx, candidate)| {
                    (current_cost[*idx] - service_cost_rate(&aqes[*idx], candidate, options))
                        .max(0.0)
                })
                .sum();
            let benefit = savings - deployment_cost(&facility.config, options);
            match &best {
                None => best = Some((key.clone(), benefit)),
                Some((best_key, best_benefit))
                    if benefit > *best_benefit || (benefit == *best_benefit && key < best_key) =>
                {
                    best = Some((key.clone(), benefit));
                }
                _ => {}
            }
        }

        let Some((best_key, benefit)) = best else {
            break;
        };
        if benefit <= 0.0 {
            break;
        }
        let facility = facilities
            .remove(&best_key)
            .expect("selected facility exists");
        let id = next_id;
        next_id += 1;
        let mut deployed_config = facility.config.clone();
        deployed_config.aggregation_id = id;
        ingest_total += deployment_cost(&deployed_config, options);
        deployed.insert(id, deployed_config);

        for (idx, candidate) in facility.uses {
            let candidate_cost = service_cost_rate(&aqes[idx], &candidate, options);
            if candidate_cost < current_cost[idx] {
                current_cost[idx] = candidate_cost;
                chosen[idx] = Some((id, candidate));
            }
        }
    }

    let assignments = aqes
        .into_iter()
        .enumerate()
        .map(|(idx, aqe)| match chosen[idx].clone() {
            Some((id, candidate)) => AQEAssignment {
                aqe,
                aggregation_id: Some(id),
                query_method: candidate.query_method,
                estimated_query_cost_per_sec: current_cost[idx],
            },
            None => AQEAssignment {
                aqe,
                aggregation_id: None,
                query_method: QueryMethod::Exact,
                estimated_query_cost_per_sec: current_cost[idx],
            },
        })
        .collect::<Vec<_>>();
    let query_total: f64 = current_cost.iter().sum();

    OptimizerSolution {
        deployed_configs: deployed,
        assignments,
        estimated_ingest_cost_per_sec: ingest_total,
        estimated_total_cost_per_sec: ingest_total + query_total,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_types::query_requirements::QueryRequirements;
    use promql_utilities::data_model::KeyByLabelNames;
    use promql_utilities::query_logics::enums::Statistic;

    fn aqe(query: &str) -> AQE {
        AQE {
            requirements: QueryRequirements {
                metric: "m".into(),
                statistics: vec![Statistic::Count],
                data_range_ms: 60_000,
                grouping_labels: KeyByLabelNames::new(vec!["key".into()]),
                spatial_filter_normalized: String::new(),
                topk_count_events: None,
                topk_labels: None,
                allow_unfiltered_summary: false,
            },
            query_strings: vec![query.into()],
            query_frequency_hz: 1.0,
            min_t_repeat_ms: 60_000,
            t_repeat_gcd_ms: 60_000,
        }
    }

    #[test]
    fn identical_aqes_share_one_deployed_config() {
        let opts = SharingGreedyOptions {
            arrival_rate_hz: 1.0,
            subpopulation_count: 1.0,
            max_error: Some(0.01),
            max_failure_probability: None,
            costs: AtomicCosts {
                exact_query_cpu_secs: 10.0,
                ..AtomicCosts::default()
            },
            weights: CostWeights::default(),
        };
        let solution = sharing_greedy_assign(vec![aqe("q1"), aqe("q2")], 60_000, &opts);
        assert_eq!(solution.deployed_configs.len(), 1);
        assert_eq!(solution.assignments.len(), 2);
        assert_eq!(
            solution.assignments[0].aggregation_id,
            solution.assignments[1].aggregation_id
        );
    }

    #[test]
    fn impossible_accuracy_leaves_exact_fallback() {
        let opts = SharingGreedyOptions {
            max_error: Some(0.0),
            ..SharingGreedyOptions::default()
        };
        let solution = sharing_greedy_assign(vec![aqe("q")], 60_000, &opts);
        assert!(solution.deployed_configs.is_empty());
        assert_eq!(solution.assignments[0].query_method, QueryMethod::Exact);
    }
}
