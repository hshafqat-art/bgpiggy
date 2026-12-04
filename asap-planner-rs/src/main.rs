use asap_planner::{
    Controller, ElasticController, ElasticRuntimeOptions, RuntimeOptions, SQLController,
    SQLRuntimeOptions, StreamingEngine,
};
use asap_types::enums::QueryLanguage;
use clap::Parser;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "asap-planner", about = "ASAP Query Planner")]
struct Args {
    /// Path to a hand-authored YAML workload config. Mutually exclusive with --query-log.
    #[arg(long = "input_config", conflicts_with = "query_log")]
    input_config: Option<PathBuf>,

    /// Path to a Prometheus query log file (newline-delimited JSON). Mutually exclusive with --input_config.
    #[arg(long = "query-log", conflicts_with = "input_config")]
    query_log: Option<PathBuf>,

    #[arg(long = "output_dir")]
    output_dir: PathBuf,

    /// Base URL of the Prometheus instance used to auto-infer metric label sets.
    /// Optional: when provided, the planner queries Prometheus for label discovery.
    /// When absent, labels are taken from the `metrics` hint in the config file.
    /// Example: http://localhost:9090
    #[arg(long = "prometheus-url", required = false)]
    prometheus_url: Option<String>,

    #[arg(long = "streaming_engine", value_enum)]
    streaming_engine: EngineArg,

    #[arg(long = "enable-punting", default_value = "false")]
    enable_punting: bool,

    #[arg(long = "range-duration-ms", default_value = "0")]
    range_duration_ms: u64,

    #[arg(long = "step-ms", default_value = "0")]
    step_ms: u64,

    #[arg(long = "query-language", value_enum, default_value = "promql")]
    query_language: QueryLanguage,

    #[arg(long = "data-ingestion-interval-ms", required = false)]
    data_ingestion_interval_ms: Option<u64>,

    /// ClickHouse base URL for auto-inferring metadata_columns when not listed
    /// in the config file. Example: http://localhost:8123
    #[arg(long = "clickhouse-url", required = false)]
    clickhouse_url: Option<String>,

    #[arg(long = "clickhouse-database", required = false)]
    clickhouse_database: Option<String>,

    /// Enable accuracy-constrained physical sketch selection for SQL.
    #[arg(long, default_value_t = false)]
    sql_greedy: bool,

    /// Select shared SQL states with workload-level greedy covering.
    #[arg(long, default_value_t = false, conflicts_with_all = ["sql_greedy", "sql_workload_optimal"])]
    sql_workload_greedy: bool,

    /// Evaluation-only MILP baseline over the same workload candidates.
    #[arg(long, default_value_t = false, conflicts_with_all = ["sql_greedy", "sql_workload_greedy"])]
    sql_workload_optimal: bool,

    #[arg(long, default_value_t = 1_000_000.0)]
    sql_estimated_rows_per_window: f64,
    #[arg(long, default_value_t = 10_000.0)]
    sql_estimated_groups: f64,
    #[arg(long, default_value_t = 100.0)]
    sql_estimated_distinct_values_per_group: f64,
    #[arg(long, default_value_t = 1.0)]
    sql_query_frequency: f64,
    /// Time horizon used to convert query cadences into execution counts for
    /// the workload-serving objective.
    #[arg(long, default_value_t = 3_600_000)]
    sql_query_cost_horizon_ms: u64,
    #[arg(long, default_value_t = 1.0)]
    sql_derivation_fanout: f64,

    #[arg(long, default_value_t = 1.0 / 1024.0)]
    sql_state_cost_weight: f64,
    #[arg(long, default_value_t = 1.0 / 1_000_000.0)]
    sql_maintenance_cost_weight: f64,
    #[arg(long, default_value_t = 1.0 / 1_000_000.0)]
    sql_derivation_cost_weight: f64,
    /// Analytical query-work weight. Defaults to the maintenance-work weight;
    /// set to zero for the resource-only ablation.
    #[arg(long, default_value = "0.000001")]
    sql_query_serving_cost_weight: Option<f64>,
    /// Deprecated compatibility flag. Frequency-weighted, assignment-aware
    /// planning is now used by both workload optimizers.
    #[arg(long, default_value_t = false)]
    sql_experimental_frequency_weighted_serving_cost: bool,
    #[arg(long, default_value_t = 32.0)]
    sql_exact_map_entry_bytes: f64,
    #[arg(long, default_value_t = 24.0)]
    sql_exact_set_entry_bytes: f64,

    /// Maximum CMS additive error as a fraction of total stream mass.
    #[arg(long)]
    sql_workload_max_cms_additive_error: Option<f64>,
    /// Maximum CMS failure probability.
    #[arg(long)]
    sql_workload_max_cms_failure_probability: Option<f64>,
    /// Maximum HLL relative standard error.
    #[arg(long)]
    sql_workload_max_hll_relative_std_error: Option<f64>,
    /// Route `execution: auto` grouped exact-set queries to the SQL backend
    /// when their projected retained state exceeds this many bytes.
    #[arg(long)]
    sql_workload_max_local_exact_set_state_bytes: Option<f64>,

    #[arg(long, default_value_t = 0.01)]
    sql_max_error: f64,

    #[arg(long, default_value_t = 0.01)]
    sql_max_failure_probability: f64,

    #[arg(short, long, action = clap::ArgAction::Count)]
    verbose: u8,
}

#[derive(clap::ValueEnum, Debug, Clone, Copy)]
enum EngineArg {
    Arroyo,
    Flink,
    Precompute,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    if args.sql_workload_greedy || args.sql_workload_optimal {
        if args.sql_workload_max_cms_additive_error.is_none()
            || args.sql_workload_max_cms_failure_probability.is_none()
            || args.sql_workload_max_hll_relative_std_error.is_none()
        {
            anyhow::bail!("workload planning requires explicit --sql-workload-max-cms-additive-error, --sql-workload-max-cms-failure-probability, and --sql-workload-max-hll-relative-std-error");
        }
    }
    if args
        .sql_query_serving_cost_weight
        .is_some_and(|weight| weight < 0.0 || !weight.is_finite())
    {
        anyhow::bail!("--sql-query-serving-cost-weight must be finite and non-negative");
    }

    tracing_subscriber::fmt()
        .with_max_level(if args.verbose > 0 {
            tracing::Level::DEBUG
        } else {
            tracing::Level::WARN
        })
        .init();

    let engine = match args.streaming_engine {
        EngineArg::Arroyo => StreamingEngine::Arroyo,
        EngineArg::Flink => StreamingEngine::Flink,
        EngineArg::Precompute => StreamingEngine::Precompute,
    };

    match args.query_language {
        QueryLanguage::promql => {
            let scrape_interval_ms = args.data_ingestion_interval_ms.ok_or_else(|| {
                anyhow::anyhow!("--data-ingestion-interval-ms is required for PromQL mode")
            })?;
            let opts = RuntimeOptions {
                data_ingestion_interval_ms: scrape_interval_ms,
                streaming_engine: engine,
                enable_punting: args.enable_punting,
                range_duration_ms: args.range_duration_ms,
                step_ms: args.step_ms,
            };
            let controller = match (args.input_config, args.query_log, args.prometheus_url) {
                (Some(config_path), None, Some(url)) => {
                    Controller::from_file(&config_path, opts, &url)?
                }
                (Some(config_path), None, None) => {
                    let yaml_str = std::fs::read_to_string(&config_path)?;
                    let config: asap_planner::ControllerConfig = serde_yaml::from_str(&yaml_str)?;
                    let schema = config.schema_from_hints();
                    Controller::from_file_with_schema(&config_path, schema, opts)?
                }
                (None, Some(log_path), Some(url)) => {
                    Controller::from_query_log(&log_path, opts, &url)?
                }
                (None, Some(_log_path), None) => {
                    anyhow::bail!(
                        "--prometheus-url is required when using --query-log \
                         (query logs have no metrics hint to fall back on)"
                    )
                }
                (None, None, _) => {
                    anyhow::bail!("provide one of --input_config or --query-log")
                }
                _ => unreachable!("clap conflicts_with prevents this combination"),
            };
            controller.generate_to_dir(&args.output_dir)?;
        }
        QueryLanguage::sql | QueryLanguage::elastic_sql => {
            let interval = args.data_ingestion_interval_ms.ok_or_else(|| {
                anyhow::anyhow!("--data-ingestion-interval-ms is required for SQL mode")
            })?;
            let config_path = args
                .input_config
                .ok_or_else(|| anyhow::anyhow!("--input_config is required for SQL mode"))?;
            let opts = SQLRuntimeOptions {
                streaming_engine: engine,
                query_evaluation_time: None,
                data_ingestion_interval_ms: interval,
                greedy_physical: args.sql_greedy.then_some(asap_planner::SqlGreedyOptions {
                    max_error: args.sql_max_error,
                    max_failure_probability: args.sql_max_failure_probability,
                }),
                workload_planner: (args.sql_workload_greedy || args.sql_workload_optimal).then(
                    || asap_planner::WorkloadPlannerOptions {
                        mode: if args.sql_workload_optimal {
                            asap_planner::WorkloadPlannerMode::Optimal
                        } else {
                            asap_planner::WorkloadPlannerMode::Greedy
                        },
                        estimates: asap_planner::WorkloadEstimates {
                            estimated_rows_per_window: args.sql_estimated_rows_per_window,
                            estimated_groups: args.sql_estimated_groups,
                            estimated_distinct_values_per_group: args
                                .sql_estimated_distinct_values_per_group,
                            query_frequency: args.sql_query_frequency,
                            derivation_fanout: args.sql_derivation_fanout,
                            query_cost_horizon_ms: args.sql_query_cost_horizon_ms,
                        },
                        weights: asap_planner::WorkloadCostWeights {
                            state_cost_weight: args.sql_state_cost_weight,
                            maintenance_cost_weight: args.sql_maintenance_cost_weight,
                            derivation_cost_weight: args.sql_derivation_cost_weight,
                            query_serving_cost_weight: args
                                .sql_query_serving_cost_weight
                                .unwrap_or(1.0 / 1_000_000.0),
                            exact_map_entry_bytes: args.sql_exact_map_entry_bytes,
                            exact_set_entry_bytes: args.sql_exact_set_entry_bytes,
                            ..Default::default()
                        },
                        max_cms_additive_error: args.sql_workload_max_cms_additive_error,
                        max_cms_failure_probability: args.sql_workload_max_cms_failure_probability,
                        max_hll_relative_std_error: args.sql_workload_max_hll_relative_std_error,
                        max_local_exact_set_state_bytes: args
                            .sql_workload_max_local_exact_set_state_bytes,
                        experimental_frequency_weighted_serving_cost: args
                            .sql_experimental_frequency_weighted_serving_cost,
                        ..Default::default()
                    },
                ),
            };
            let controller = match args.clickhouse_url {
                Some(ref url) => SQLController::from_file_with_discovery(
                    &config_path,
                    url,
                    args.clickhouse_database.as_deref().unwrap_or("default"),
                    opts,
                )?,
                None => SQLController::from_file(&config_path, opts)?,
            };
            controller.generate_to_dir(&args.output_dir)?;
        }
        QueryLanguage::elastic_querydsl => {
            let interval = args.data_ingestion_interval_ms.ok_or_else(|| {
                anyhow::anyhow!(
                    "--data-ingestion-interval-ms is required for Elasticsearch DSL mode"
                )
            })?;
            let config_path = args.input_config.ok_or_else(|| {
                anyhow::anyhow!("--input_config is required for Elasticsearch DSL mode")
            })?;
            let opts = ElasticRuntimeOptions {
                streaming_engine: engine,
                data_ingestion_interval_ms: interval,
            };
            ElasticController::from_file(&config_path, opts)?.generate_to_dir(&args.output_dir)?;
        }
    }

    println!("Generated configs in {}", args.output_dir.display());
    Ok(())
}
