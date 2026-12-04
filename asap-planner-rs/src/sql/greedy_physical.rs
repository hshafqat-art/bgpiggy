use indexmap::IndexMap;
use promql_utilities::query_logics::enums::AggregationType;
use serde_json::Value;

use crate::planner::agg_config::IntermediateAggConfig;

#[derive(Debug, Clone, Copy)]
pub struct SqlGreedyOptions {
    pub max_error: f64,
    pub max_failure_probability: f64,
}

impl Default for SqlGreedyOptions {
    fn default() -> Self {
        Self {
            max_error: 0.01,
            max_failure_probability: 0.01,
        }
    }
}

fn choose_cms(max_error: f64, max_failure: f64) -> (u64, u64) {
    const WIDTHS: &[u64] = &[512, 1024, 2048, 4096, 8192, 16384, 32768, 65536];
    const DEPTHS: &[u64] = &[3, 5, 7];
    let width = WIDTHS
        .iter()
        .copied()
        .find(|w| std::f64::consts::E / *w as f64 <= max_error)
        .unwrap_or(65536);
    let depth = DEPTHS
        .iter()
        .copied()
        .find(|d| (-(*d as f64)).exp() <= max_failure)
        .unwrap_or(7);
    (width, depth)
}

fn tune(cfg: &mut IntermediateAggConfig, opts: SqlGreedyOptions) {
    match cfg.aggregation_type {
        AggregationType::CountMinSketch | AggregationType::CountMinSketchWithHeap => {
            let (width, depth) = choose_cms(
                opts.max_error.max(f64::EPSILON),
                opts.max_failure_probability.max(f64::EPSILON),
            );
            cfg.parameters.insert("width".into(), Value::from(width));
            cfg.parameters.insert("depth".into(), Value::from(depth));
        }
        AggregationType::HLL => {
            let precision = (4_u64..=18)
                .find(|p| 1.04 / (2_f64.powi(*p as i32)).sqrt() <= opts.max_error)
                .unwrap_or(18);
            cfg.parameters
                .insert("precision".into(), Value::from(precision));
        }
        AggregationType::DatasketchesKLL => {
            let k = [200_u64, 500, 1000, 2000, 4096, 10000, 16384]
                .into_iter()
                .find(|k| 1.0 / (*k as f64).sqrt() <= opts.max_error)
                .unwrap_or(4096);
            cfg.parameters.insert("K".into(), Value::from(k));
        }
        AggregationType::HydraKLL => {
            let k = [20_u64, 50, 100, 200, 500, 1000, 4096, 10000, 16384]
                .into_iter()
                .find(|k| 1.0 / (*k as f64).sqrt() <= opts.max_error)
                .unwrap_or(4096);
            cfg.parameters.insert("k".into(), Value::from(k));
        }
        _ => {}
    }
}

/// Select the smallest enumerated physical sketch parameters satisfying the
/// workload accuracy constraint, then rebuild canonical keys and sharing.
/// Query bundles are rewritten as a unit, so composed SQL queries retain all
/// of their required summaries.
pub fn optimize_sql_physical_plan(
    dedup_map: &mut IndexMap<String, IntermediateAggConfig>,
    query_keys_map: &mut IndexMap<String, Vec<(String, Option<u64>)>>,
    opts: SqlGreedyOptions,
) {
    let old = std::mem::take(dedup_map);
    let mut key_rewrite = std::collections::HashMap::new();
    for (old_key, mut cfg) in old {
        tune(&mut cfg, opts);
        let new_key = cfg.identifying_key();
        key_rewrite.insert(old_key, new_key.clone());
        dedup_map.entry(new_key).or_insert(cfg);
    }
    for requirements in query_keys_map.values_mut() {
        for (key, _) in requirements.iter_mut() {
            if let Some(new_key) = key_rewrite.get(key) {
                *key = new_key.clone();
            }
        }
        requirements.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
    }
}
