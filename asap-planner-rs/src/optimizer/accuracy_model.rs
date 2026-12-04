use asap_types::aggregation_config::AggregationConfig;
use promql_utilities::query_logics::enums::AggregationType;

/// Planner-side analytical error estimate.  These are conservative design
/// estimates used to reject obviously undersized candidates; evaluation still
/// reports measured workload error.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AccuracyEstimate {
    /// Estimated additive error as a fraction of total stream mass.  This is
    /// the standard CMS epsilon guarantee; it must not be described as a
    /// per-key relative-error guarantee.
    pub additive_fraction_error: Option<f64>,
    /// Estimated relative error when the sketch family provides that kind of
    /// guarantee (for example HLL cardinality estimation).
    pub relative_error: Option<f64>,
    /// Failure probability for probabilistic bounds, when available.
    pub failure_probability: Option<f64>,
    /// Normalized rank error for quantile sketches, when available.
    pub rank_error: Option<f64>,
}

impl AccuracyEstimate {
    pub fn exact() -> Self {
        Self {
            additive_fraction_error: Some(0.0),
            relative_error: Some(0.0),
            failure_probability: Some(0.0),
            rank_error: Some(0.0),
        }
    }
}

fn parameter(config: &AggregationConfig, name: &str, default: u64) -> u64 {
    config
        .parameters
        .get(name)
        .and_then(|v| v.as_u64())
        .unwrap_or(default)
        .max(1)
}

pub fn estimate_accuracy(config: &AggregationConfig) -> AccuracyEstimate {
    match config.aggregation_type {
        AggregationType::CountMinSketch | AggregationType::CountMinSketchWithHeap => {
            let width = parameter(config, "width", 1024) as f64;
            let depth = parameter(config, "depth", 3) as f64;
            AccuracyEstimate {
                // Standard CMS additive-frequency bound: epsilon ~= e / width.
                additive_fraction_error: Some(std::f64::consts::E / width),
                relative_error: None,
                failure_probability: Some((-depth).exp()),
                rank_error: None,
            }
        }
        AggregationType::HLL => {
            let precision = parameter(config, "precision", 14).min(63) as i32;
            let registers = 2_f64.powi(precision);
            AccuracyEstimate {
                additive_fraction_error: None,
                relative_error: Some(1.04 / registers.sqrt()),
                failure_probability: None,
                rank_error: None,
            }
        }
        AggregationType::DatasketchesKLL => {
            let k = parameter(config, "K", 500) as f64;
            AccuracyEstimate {
                additive_fraction_error: None,
                relative_error: None,
                failure_probability: None,
                // A planning approximation. Calibrate against the concrete KLL
                // implementation before presenting this as a formal guarantee.
                rank_error: Some(1.0 / k.sqrt()),
            }
        }
        AggregationType::HydraKLL => {
            let k = parameter(config, "k", 20) as f64;
            AccuracyEstimate {
                additive_fraction_error: None,
                relative_error: None,
                failure_probability: None,
                rank_error: Some(1.0 / k.sqrt()),
            }
        }
        _ => AccuracyEstimate::exact(),
    }
}

pub fn meets_error_bound(config: &AggregationConfig, max_error: f64) -> bool {
    let estimate = estimate_accuracy(config);
    estimate
        .relative_error
        .or(estimate.additive_fraction_error)
        .or(estimate.rank_error)
        .is_some_and(|error| error <= max_error)
}

pub fn meets_failure_bound(config: &AggregationConfig, max_failure_probability: f64) -> bool {
    estimate_accuracy(config)
        .failure_probability
        .is_none_or(|probability| probability <= max_failure_probability)
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_types::enums::WindowType;
    use promql_utilities::data_model::KeyByLabelNames;
    use serde_json::json;
    use std::collections::HashMap;

    fn config(kind: AggregationType, params: &[(&str, u64)]) -> AggregationConfig {
        AggregationConfig::new(
            0,
            kind,
            String::new(),
            params
                .iter()
                .map(|(k, v)| ((*k).to_string(), json!(v)))
                .collect::<HashMap<_, _>>(),
            KeyByLabelNames::empty(),
            KeyByLabelNames::empty(),
            KeyByLabelNames::empty(),
            String::new(),
            60_000,
            60_000,
            WindowType::Tumbling,
            0,
            String::new(),
            "m".into(),
            None,
            None,
            None,
            None,
        )
    }

    #[test]
    fn wider_cms_has_lower_error() {
        let small = config(
            AggregationType::CountMinSketch,
            &[("width", 1024), ("depth", 3)],
        );
        let large = config(
            AggregationType::CountMinSketch,
            &[("width", 8192), ("depth", 5)],
        );
        assert!(
            estimate_accuracy(&large).additive_fraction_error
                < estimate_accuracy(&small).additive_fraction_error
        );
        assert!(
            estimate_accuracy(&large).failure_probability
                < estimate_accuracy(&small).failure_probability
        );
    }

    #[test]
    fn hll_precision_controls_relative_error() {
        let p12 = config(AggregationType::HLL, &[("precision", 12)]);
        let p14 = config(AggregationType::HLL, &[("precision", 14)]);
        assert!(estimate_accuracy(&p14).relative_error < estimate_accuracy(&p12).relative_error);
    }
}
