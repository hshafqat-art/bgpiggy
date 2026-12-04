//! Offline runner for the optimization-based sketch/config selector.
//!
//! Standalone: not wired into `asap-planner`/`Controller::generate()` yet. Lets
//! you exercise `run_greedy_pipeline` against real workload configs while the
//! optimizer module is still under development (Phase 2 of issue #405).

use std::path::PathBuf;

use asap_planner::optimizer::{
    run_greedy_pipeline, run_sharing_greedy_pipeline, AtomicCosts, CostWeights,
    SharingGreedyOptions,
};
use asap_planner::ControllerConfig;
use clap::Parser;

#[derive(Parser, Debug)]
#[command(
    name = "asap-optimizer-cli",
    about = "Offline runner for the optimization-based sketch/config selector (not wired into asap-planner yet)"
)]
struct Args {
    /// Path to a YAML workload config (same format as `asap-planner --input_config`).
    #[arg(long = "input_config")]
    input_config: PathBuf,

    #[arg(long = "data-ingestion-interval-ms")]
    data_ingestion_interval_ms: u64,

    /// Arrival rate (items/sec) applied uniformly to candidates. Use a measured
    /// post-filter rate for a representative stream.
    #[arg(long = "rho", default_value = "1.0", value_parser = parse_positive_finite)]
    rho: f64,

    /// Share identical feasible physical configurations across AQEs and pick
    /// facilities by marginal workload benefit.
    #[arg(long, default_value_t = false)]
    sharing: bool,

    /// Optional maximum analytical error: CMS additive fraction, HLL relative
    /// error, or KLL normalized-rank error (for example 0.01).
    #[arg(long)]
    max_error: Option<f64>,

    /// Optional maximum probability that the analytical error bound fails.
    #[arg(long)]
    max_failure_probability: Option<f64>,

    /// Estimated number of grouping-key values maintained by each candidate.
    /// Obtain this from representative-data cardinalities when possible.
    #[arg(long, default_value = "1", value_parser = parse_positive_finite)]
    subpopulations: f64,

    /// Optional JSON file containing measured AtomicCosts fields.
    #[arg(long)]
    cost_calibration: Option<PathBuf>,

    /// Optional JSON file containing CostWeights fields.
    #[arg(long)]
    cost_weights: Option<PathBuf>,

    #[arg(short, long, action = clap::ArgAction::Count)]
    verbose: u8,
}

fn parse_positive_finite(s: &str) -> Result<f64, String> {
    let v: f64 = s.parse().map_err(|_| format!("not a valid number: {s}"))?;
    if !v.is_finite() || v <= 0.0 {
        return Err(format!("--rho must be a positive finite number, got {v}"));
    }
    Ok(v)
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    tracing_subscriber::fmt()
        .with_max_level(if args.verbose > 0 {
            tracing::Level::DEBUG
        } else {
            tracing::Level::INFO
        })
        .init();

    let yaml_str = std::fs::read_to_string(&args.input_config)?;
    let config: ControllerConfig = serde_yaml::from_str(&yaml_str)?;
    let schema = config.schema_from_hints();
    let costs: AtomicCosts = match &args.cost_calibration {
        Some(path) => serde_json::from_str(&std::fs::read_to_string(path)?)?,
        None => AtomicCosts::default(),
    };
    let weights: CostWeights = match &args.cost_weights {
        Some(path) => serde_json::from_str(&std::fs::read_to_string(path)?)?,
        None => CostWeights::default(),
    };

    let (streaming, inference) = if args.sharing {
        run_sharing_greedy_pipeline(
            &config,
            &schema,
            args.data_ingestion_interval_ms,
            SharingGreedyOptions {
                arrival_rate_hz: args.rho,
                subpopulation_count: args.subpopulations,
                max_error: args.max_error,
                max_failure_probability: args.max_failure_probability,
                costs,
                weights,
            },
        )
    } else {
        run_greedy_pipeline(&config, &schema, args.data_ingestion_interval_ms, args.rho)
    };

    let deployed = streaming.get_all_aggregation_configs();
    println!("=== Deployed streaming configs: {} ===", deployed.len());
    for (id, cfg) in deployed {
        println!(
            "  [{id}] {} sub_type={:?} window={}ms slide={}ms type={:?} metric={} params={:?}",
            cfg.aggregation_type,
            cfg.aggregation_sub_type,
            cfg.window_size_ms,
            cfg.slide_interval_ms,
            cfg.window_type,
            cfg.metric,
            cfg.parameters,
        );
    }

    println!("\n=== Query configs: {} ===", inference.query_configs.len());
    for qc in &inference.query_configs {
        println!("  \"{}\" -> {:?}", qc.query, qc.aggregations);
    }

    Ok(())
}
