use asap_types::aggregation_config::AggregationConfig;
use promql_utilities::query_logics::enums::AggregationType;

fn parameter(config: &AggregationConfig, name: &str, default: u64) -> u64 {
    config
        .parameters
        .get(name)
        .and_then(|v| v.as_u64())
        .unwrap_or(default)
}

/// Approximate bytes for one maintained sketch instance. This deliberately
/// excludes key/cardinality multiplication, which requires data statistics.
pub fn estimate_instance_bytes(config: &AggregationConfig) -> f64 {
    match config.aggregation_type {
        AggregationType::CountMinSketch => {
            (parameter(config, "width", 1024) * parameter(config, "depth", 3) * 8) as f64
        }
        AggregationType::CountMinSketchWithHeap => {
            let cms = parameter(config, "width", 1024) * parameter(config, "depth", 3) * 8;
            // Key, estimate, heap bookkeeping and allocator overhead.
            let heap = parameter(config, "heapsize", 200) * 64;
            (cms + heap) as f64
        }
        AggregationType::HLL => {
            let precision = parameter(config, "precision", 14).min(63) as u32;
            (1_u64 << precision) as f64
        }
        AggregationType::DatasketchesKLL => (parameter(config, "K", 500) * 16) as f64,
        AggregationType::HydraKLL => {
            (parameter(config, "row_num", 3)
                * parameter(config, "col_num", 1024)
                * parameter(config, "k", 20)
                * 8) as f64
        }
        // Exact keyed structures are data-dependent. A calibrated cardinality
        // estimate should replace this conservative placeholder.
        AggregationType::SetAggregator | AggregationType::DeltaSetAggregator => 64.0,
        _ => 32.0,
    }
}

/// Relative ingest work per input observation.
pub fn estimate_update_operations(config: &AggregationConfig) -> f64 {
    match config.aggregation_type {
        AggregationType::CountMinSketch | AggregationType::CountMinSketchWithHeap => {
            parameter(config, "depth", 3) as f64
        }
        AggregationType::HLL => 1.0,
        AggregationType::DatasketchesKLL => 2.0,
        AggregationType::HydraKLL => parameter(config, "row_num", 3) as f64,
        _ => 1.0,
    }
}
