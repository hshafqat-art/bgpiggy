use asap_planner::{ControllerError, SQLController, SQLRuntimeOptions, StreamingEngine};

// ── helpers ──────────────────────────────────────────────────────────────────

fn sql_opts() -> SQLRuntimeOptions {
    SQLRuntimeOptions {
        streaming_engine: StreamingEngine::Arroyo,
        // Fixed evaluation time so NOW()-relative timestamps are deterministic.
        query_evaluation_time: Some(1_000_000.0),
        data_ingestion_interval_ms: 15_000,
        greedy_physical: None,
        workload_planner: None,
    }
}

fn lag_transition_query() -> &'static str {
    "SELECT prefix, countIf(previous_path != as_path) AS changes FROM \
        (SELECT prefix, as_path, lagInFrame(as_path) OVER (PARTITION BY prefix ORDER BY timestamp) \
        AS previous_path FROM bgp.bgp_updates WHERE collector = 'rrc00' AND operation = 'A' \
        AND timestamp >= '2024-01-01 00:00:00' AND timestamp < '2024-01-02 00:00:00') \
        GROUP BY prefix ORDER BY changes DESC LIMIT 10"
}

fn lag_transition_yaml(repetition_delay_ms: u64) -> String {
    let query = lag_transition_query();
    format!(
        r#"
tables:
  - name: bgp.bgp_updates
    time_column: timestamp
    value_columns: [value]
    metadata_columns: [prefix, as_path, collector, operation]
query_groups:
  - id: 1
    repetition_delay_ms: {repetition_delay_ms}
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - "{query}"
aggregate_cleanup:
  policy: read_based
"#
    )
}

#[test]
fn lag_transition_planner_preserves_source_population_for_aligned_windows() {
    let query = lag_transition_query();
    let yaml = lag_transition_yaml(86_400_000);
    let output = SQLController::from_yaml(&yaml, sql_opts())
        .unwrap()
        .generate()
        .unwrap();
    assert!(output.punted_queries.is_empty());
    let streaming: serde_yaml::Value =
        serde_yaml::from_str(&output.to_streaming_yaml_string().unwrap()).unwrap();
    let cfg = &streaming["stateful_transitions"][0];
    let expected =
        sql_utilities::ast_matching::pattern_rewrites::parse_lag_transition_query(query).unwrap();
    assert_eq!(
        cfg["source_filter"].as_str(),
        Some(expected.window_independent_source_filter.as_str())
    );
    assert!(!cfg["source_filter"]
        .as_str()
        .unwrap_or_default()
        .contains("timestamp"));
    assert_eq!(
        cfg["metric_name"].as_str(),
        Some(expected.window_independent_derived_metric().as_str())
    );
}

#[test]
fn lag_transition_planner_automatically_maintains_exact_moving_windows() {
    let yaml = lag_transition_yaml(60_000);
    let output = SQLController::from_yaml(&yaml, sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert!(output.punted_queries.is_empty());
    assert_eq!(output.inference_query_count(), 1);
    let streaming: serde_yaml::Value =
        serde_yaml::from_str(&output.to_streaming_yaml_string().unwrap()).unwrap();
    assert_eq!(
        streaming["stateful_transitions"][0]["ordered_summary"].as_bool(),
        Some(true)
    );
    let aggregations = streaming["aggregations"].as_sequence().unwrap();
    assert!(aggregations.iter().any(|aggregation| {
        aggregation["aggregationType"].as_str() == Some("OrderedTransition")
    }));
}

#[test]
fn workload_optimizer_preserves_ordered_transition_representation() {
    let yaml = lag_transition_yaml(60_000);
    let mut options = sql_opts();
    options.workload_planner = Some(asap_planner::WorkloadPlannerOptions {
        max_cms_additive_error: Some(0.003),
        max_cms_failure_probability: Some(0.05),
        max_hll_relative_std_error: Some(0.01),
        max_local_exact_set_state_bytes: Some(536_870_912.0),
        ..Default::default()
    });
    let output = SQLController::from_yaml(&yaml, options)
        .unwrap()
        .generate()
        .unwrap();

    assert!(output.punted_queries.is_empty());
    let streaming: serde_yaml::Value =
        serde_yaml::from_str(&output.to_streaming_yaml_string().unwrap()).unwrap();
    let aggregations = streaming["aggregations"].as_sequence().unwrap();
    assert!(aggregations.iter().any(|aggregation| {
        aggregation["aggregationType"].as_str() == Some("OrderedTransition")
    }));
    assert!(!aggregations.iter().any(|aggregation| {
        aggregation["metric"].as_str().is_some_and(|metric| {
            metric.starts_with("derived_lag_transition_")
                && aggregation["aggregationType"].as_str() == Some("MultipleSum")
        })
    }));
}

/// Single-query config with a 3-column metadata schema.
///
/// Schema: metrics_table
///   time_column       : time
///   value_columns     : [cpu_usage]
///   metadata_columns  : [hostname, datacenter, region]
/// data_ingestion_interval_ms = 15_000 ms
fn one_query_config(query: &str, t_repeat_ms: u64) -> String {
    format!(
        r#"
tables:
  - name: metrics_table
    time_column: time
    value_columns: [cpu_usage]
    metadata_columns: [hostname, datacenter, region]
query_groups:
  - id: 1
    repetition_delay_ms: {t_repeat_ms}
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        {query}
aggregate_cleanup:
  policy: read_based
"#
    )
}

// ── single-query happy-path tests ─────────────────────────────────────────────
//
// All queries: SELECT <agg>(cpu_usage) FROM metrics_table
//              WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW()
//              GROUP BY datacenter
//
// With 3 metadata columns [hostname, datacenter, region] and GROUP BY datacenter:
//   rollup    = [hostname, region]  (the two NOT in GROUP BY)
//   grouping  = [datacenter]
//   aggregated = []                 (no label-level aggregation dimension in SQL)
//
// Each test checks ALL observable plan properties:
//   - streaming_aggregation_count
//   - inference_query_count (always 1)
//   - aggregation types present
//   - tumbling window size
//   - table_name and value_column
//   - label routing: rollup / grouping / aggregated
//   - inference cleanup param

// ── aggregate-type coverage (T = 300 s, range = 300 s) ───────────────────────

/// SUM is Approximate → CountMinSketch + DeltaSetAggregator.
/// window = range = 300 s, cleanup = ceil(300 / 300) = 1.
#[test]
fn temporal_sum() {
    let q = "SELECT SUM(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let out = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 2);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("CountMinSketch"));
    assert!(out.has_aggregation_type("DeltaSetAggregator"));
    assert!(out.all_tumbling_window_sizes_eq(300_000));
    assert_eq!(
        out.aggregation_table_name("CountMinSketch"),
        Some("metrics_table".to_string())
    );
    assert_eq!(
        out.aggregation_value_column("CountMinSketch"),
        Some("cpu_usage".to_string())
    );
    let mut rollup = out.aggregation_labels("CountMinSketch", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["hostname".to_string(), "region".to_string()]);
    assert_eq!(
        out.aggregation_labels("CountMinSketch", "grouping"),
        Vec::<String>::new()
    );
    assert_eq!(
        out.aggregation_labels("CountMinSketch", "aggregated"),
        vec!["datacenter".to_string()]
    );
    assert_eq!(out.inference_cleanup_param(q), Some(1));
}

/// COUNT is Approximate → CountMinSketch + DeltaSetAggregator (identical plan to SUM).
/// window = 300 s, cleanup = 1.
#[test]
fn temporal_count() {
    let q = "SELECT COUNT(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let out = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 2);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("CountMinSketch"));
    assert!(out.has_aggregation_type("DeltaSetAggregator"));
    assert!(out.all_tumbling_window_sizes_eq(300_000));
    assert_eq!(
        out.aggregation_table_name("CountMinSketch"),
        Some("metrics_table".to_string())
    );
    assert_eq!(
        out.aggregation_value_column("CountMinSketch"),
        Some("cpu_usage".to_string())
    );
    let mut rollup = out.aggregation_labels("CountMinSketch", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["hostname".to_string(), "region".to_string()]);
    assert_eq!(
        out.aggregation_labels("CountMinSketch", "grouping"),
        Vec::<String>::new()
    );
    assert_eq!(
        out.aggregation_labels("CountMinSketch", "aggregated"),
        vec!["datacenter".to_string()]
    );
    assert_eq!(out.inference_cleanup_param(q), Some(1));
}

/// MIN is Exact → MultipleMinMax only (no DeltaSetAggregator).
/// window = 300 s, cleanup = 1.
#[test]
fn temporal_min() {
    let q = "SELECT MIN(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let out = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 1);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("MultipleMinMax"));
    assert!(!out.has_aggregation_type("DeltaSetAggregator"));
    assert!(out.all_tumbling_window_sizes_eq(300_000));
    assert_eq!(
        out.aggregation_table_name("MultipleMinMax"),
        Some("metrics_table".to_string())
    );
    assert_eq!(
        out.aggregation_value_column("MultipleMinMax"),
        Some("cpu_usage".to_string())
    );
    let mut rollup = out.aggregation_labels("MultipleMinMax", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["hostname".to_string(), "region".to_string()]);
    assert_eq!(
        out.aggregation_labels("MultipleMinMax", "grouping"),
        Vec::<String>::new()
    );
    assert_eq!(
        out.aggregation_labels("MultipleMinMax", "aggregated"),
        vec!["datacenter".to_string()]
    );
    assert_eq!(out.inference_cleanup_param(q), Some(1));
}

/// MAX is Exact → MultipleMinMax only (identical plan to MIN).
/// window = 300 s, cleanup = 1.
#[test]
fn temporal_max() {
    let q = "SELECT MAX(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let out = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 1);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("MultipleMinMax"));
    assert!(!out.has_aggregation_type("DeltaSetAggregator"));
    assert!(out.all_tumbling_window_sizes_eq(300_000));
    assert_eq!(
        out.aggregation_table_name("MultipleMinMax"),
        Some("metrics_table".to_string())
    );
    assert_eq!(
        out.aggregation_value_column("MultipleMinMax"),
        Some("cpu_usage".to_string())
    );
    let mut rollup = out.aggregation_labels("MultipleMinMax", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["hostname".to_string(), "region".to_string()]);
    assert_eq!(
        out.aggregation_labels("MultipleMinMax", "grouping"),
        Vec::<String>::new()
    );
    assert_eq!(
        out.aggregation_labels("MultipleMinMax", "aggregated"),
        vec!["datacenter".to_string()]
    );
    assert_eq!(out.inference_cleanup_param(q), Some(1));
}

/// AVG decomposes into SUM + COUNT → 2 CountMinSketch + 1 DeltaSetAggregator (deduped) = 3 total.
/// window = 300 s, cleanup = 1.
#[test]
fn temporal_avg() {
    let q = "SELECT AVG(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let out = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 3);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("CountMinSketch"));
    assert!(out.has_aggregation_type("DeltaSetAggregator"));
    assert!(out.all_tumbling_window_sizes_eq(300_000));
    assert_eq!(
        out.aggregation_table_name("CountMinSketch"),
        Some("metrics_table".to_string())
    );
    assert_eq!(
        out.aggregation_value_column("CountMinSketch"),
        Some("cpu_usage".to_string())
    );
    let mut rollup = out.aggregation_labels("CountMinSketch", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["hostname".to_string(), "region".to_string()]);
    assert_eq!(
        out.aggregation_labels("CountMinSketch", "grouping"),
        Vec::<String>::new()
    );
    assert_eq!(
        out.aggregation_labels("CountMinSketch", "aggregated"),
        vec!["datacenter".to_string()]
    );
    assert_eq!(out.inference_cleanup_param(q), Some(1));
}

/// QUANTILE (Clickhouse parametric syntax) → DatasketchesKLL only (no DeltaSetAggregator).
/// window = 300 s, cleanup = 1.
#[test]
fn temporal_quantile() {
    let q = "SELECT quantile(0.95)(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let out = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 1);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("DatasketchesKLL"));
    assert!(!out.has_aggregation_type("DeltaSetAggregator"));
    assert!(out.all_tumbling_window_sizes_eq(300_000));
    assert_eq!(
        out.aggregation_table_name("DatasketchesKLL"),
        Some("metrics_table".to_string())
    );
    assert_eq!(
        out.aggregation_value_column("DatasketchesKLL"),
        Some("cpu_usage".to_string())
    );
    let mut rollup = out.aggregation_labels("DatasketchesKLL", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["hostname".to_string(), "region".to_string()]);
    assert_eq!(
        out.aggregation_labels("DatasketchesKLL", "grouping"),
        vec!["datacenter".to_string()]
    );
    assert_eq!(
        out.aggregation_labels("DatasketchesKLL", "aggregated"),
        Vec::<String>::new()
    );
    assert_eq!(out.inference_cleanup_param(q), Some(1));
}

// ── Half-open time range: `time >= A AND time < B` (issue #408) ───────────────
//
// The planner shares the SQL time-clause parser with the query engine, so the
// half-open form must produce a plan identical to the equivalent `BETWEEN`.
// These tests close the end-to-end loop at the planner layer and guard against
// future parser refactors silently dropping half-open support.

/// Half-open `time >= DATEADD(s, -300, NOW()) AND time < NOW()` must generate
/// the exact same plan as the `BETWEEN`-based `temporal_quantile` test
/// (DatasketchesKLL, window = 300 s, grouping = [datacenter],
/// rollup = [hostname, region], cleanup = 1).
#[test]
fn temporal_quantile_half_open() {
    let q = "SELECT quantile(0.95)(cpu_usage) FROM metrics_table WHERE time >= DATEADD(s, -300, NOW()) AND time < NOW() GROUP BY datacenter";
    let out = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 1);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("DatasketchesKLL"));
    assert!(!out.has_aggregation_type("DeltaSetAggregator"));
    assert!(out.all_tumbling_window_sizes_eq(300_000));
    assert_eq!(
        out.aggregation_table_name("DatasketchesKLL"),
        Some("metrics_table".to_string())
    );
    assert_eq!(
        out.aggregation_value_column("DatasketchesKLL"),
        Some("cpu_usage".to_string())
    );
    let mut rollup = out.aggregation_labels("DatasketchesKLL", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["hostname".to_string(), "region".to_string()]);
    assert_eq!(
        out.aggregation_labels("DatasketchesKLL", "grouping"),
        vec!["datacenter".to_string()]
    );
    assert_eq!(
        out.aggregation_labels("DatasketchesKLL", "aggregated"),
        Vec::<String>::new()
    );
    assert_eq!(out.inference_cleanup_param(q), Some(1));
}

/// Strict operator policy at the planner layer: a `>` lower bound / `<=` upper
/// bound combination is not a recognized half-open range, so the time clause
/// fails to parse and the controller surfaces a `SqlParse` error rather than
/// generating a plan with the wrong (silently half-open) window.
#[test]
fn half_open_gt_lte_returns_sql_parse_error() {
    let q = "SELECT quantile(0.95)(cpu_usage) FROM metrics_table WHERE time > DATEADD(s, -300, NOW()) AND time <= NOW() GROUP BY datacenter";
    let result = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate();
    assert!(matches!(result, Err(ControllerError::SqlParse(_))));
}

// ── Elastic SQL syntax variants ───────────────────────────────────────────────
//
// These three tests exercise syntactic forms used by Elastic:
//   1. PERCENTILE(col, integer_percentile)  — integer 0–100, col-first arg order
//   2. DATEADD('s', …)                      — quoted unit string
//   3. CAST('…' AS DATETIME)                — absolute timestamp bounds
//
// All produce the same plan as temporal_quantile: DatasketchesKLL, no
// DeltaSetAggregator, one streaming config, window = T = 300 s, cleanup = 1.

/// PERCENTILE(col, 95) is the Elastic aggregation syntax.
/// The parser normalises it to QUANTILE internally, so the plan is identical
/// to temporal_quantile (DatasketchesKLL, grouping = [datacenter], rollup = [hostname, region]).
#[test]
fn temporal_quantile_percentile_syntax() {
    let q = "SELECT PERCENTILE(cpu_usage, 95) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let out = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 1);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("DatasketchesKLL"));
    assert!(!out.has_aggregation_type("DeltaSetAggregator"));
    assert!(out.all_tumbling_window_sizes_eq(300_000));
    assert_eq!(
        out.aggregation_table_name("DatasketchesKLL"),
        Some("metrics_table".to_string())
    );
    assert_eq!(
        out.aggregation_value_column("DatasketchesKLL"),
        Some("cpu_usage".to_string())
    );
    let mut rollup = out.aggregation_labels("DatasketchesKLL", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["hostname".to_string(), "region".to_string()]);
    assert_eq!(
        out.aggregation_labels("DatasketchesKLL", "grouping"),
        vec!["datacenter".to_string()]
    );
    assert_eq!(
        out.aggregation_labels("DatasketchesKLL", "aggregated"),
        Vec::<String>::new()
    );
    assert_eq!(out.inference_cleanup_param(q), Some(1));
}

/// DATEADD('s', …) — quoted unit string (Elastic style) vs unquoted `s`.
/// The parser accepts both forms; the plan must be identical to temporal_quantile.
#[test]
fn temporal_quantile_quoted_dateadd_unit() {
    let q = "SELECT PERCENTILE(cpu_usage, 95) FROM metrics_table WHERE time BETWEEN DATEADD('s', -300, NOW()) AND NOW() GROUP BY datacenter";
    let out = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 1);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("DatasketchesKLL"));
    assert!(!out.has_aggregation_type("DeltaSetAggregator"));
    assert!(out.all_tumbling_window_sizes_eq(300_000));
    assert_eq!(
        out.aggregation_table_name("DatasketchesKLL"),
        Some("metrics_table".to_string())
    );
    assert_eq!(
        out.aggregation_value_column("DatasketchesKLL"),
        Some("cpu_usage".to_string())
    );
    let mut rollup = out.aggregation_labels("DatasketchesKLL", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["hostname".to_string(), "region".to_string()]);
    assert_eq!(
        out.aggregation_labels("DatasketchesKLL", "grouping"),
        vec!["datacenter".to_string()]
    );
    assert_eq!(
        out.aggregation_labels("DatasketchesKLL", "aggregated"),
        Vec::<String>::new()
    );
    assert_eq!(out.inference_cleanup_param(q), Some(1));
}

/// Full Elastic syntax: PERCENTILE(col, N) + DATEADD('s', …) + CAST('…' AS DATETIME).
/// Absolute timestamp bounds replace NOW(); the 300 s range still yields cleanup = 1.
#[test]
fn temporal_quantile_cast_datetime_bounds() {
    let q = "SELECT PERCENTILE(cpu_usage, 95) FROM metrics_table WHERE time BETWEEN DATEADD('s', -300, CAST('2024-01-01T00:05:00Z' AS DATETIME)) AND CAST('2024-01-01T00:05:00Z' AS DATETIME) GROUP BY datacenter";
    let out = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 1);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("DatasketchesKLL"));
    assert!(!out.has_aggregation_type("DeltaSetAggregator"));
    assert!(out.all_tumbling_window_sizes_eq(300_000));
    assert_eq!(
        out.aggregation_table_name("DatasketchesKLL"),
        Some("metrics_table".to_string())
    );
    assert_eq!(
        out.aggregation_value_column("DatasketchesKLL"),
        Some("cpu_usage".to_string())
    );
    let mut rollup = out.aggregation_labels("DatasketchesKLL", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["hostname".to_string(), "region".to_string()]);
    assert_eq!(
        out.aggregation_labels("DatasketchesKLL", "grouping"),
        vec!["datacenter".to_string()]
    );
    assert_eq!(
        out.aggregation_labels("DatasketchesKLL", "aggregated"),
        Vec::<String>::new()
    );
    assert_eq!(out.inference_cleanup_param(q), Some(1));
}

// ── COUNT(DISTINCT) / HLL (spatial 1 s) ───────────────────────────────────────

fn netflow_one_query_config(query: &str, t_repeat_ms: u64) -> String {
    format!(
        r#"
tables:
  - name: netflow_table
    time_column: time
    value_columns: [pkt_len, dstip]
    metadata_columns: [srcip, dstip, proto]
query_groups:
  - id: 1
    repetition_delay_ms: {t_repeat_ms}
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        {query}
aggregate_cleanup:
  policy: no_cleanup
"#
    )
}

fn sql_opts_1s_ingest() -> SQLRuntimeOptions {
    SQLRuntimeOptions {
        streaming_engine: StreamingEngine::Arroyo,
        query_evaluation_time: Some(1_000_000.0),
        data_ingestion_interval_ms: 1_000,
        greedy_physical: None,
        workload_planner: None,
    }
}

/// COUNT(DISTINCT dstip) GROUP BY srcip, 1 s window → HLL, grouping [srcip], empty rollup.
#[test]
fn spatial_count_distinct_hll() {
    let q = "SELECT srcip, COUNT(DISTINCT dstip) AS unique_peers FROM netflow_table WHERE time BETWEEN DATEADD(s, -11, NOW()) AND DATEADD(s, -10, NOW()) GROUP BY srcip";
    let out = SQLController::from_yaml(&netflow_one_query_config(q, 1_000), sql_opts_1s_ingest())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 1);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("HLL"));
    assert!(!out.has_aggregation_type("DeltaSetAggregator"));
    assert!(out.all_tumbling_window_sizes_eq(1_000));
    assert_eq!(
        out.aggregation_table_name("HLL"),
        Some("netflow_table".to_string())
    );
    assert_eq!(
        out.aggregation_value_column("HLL"),
        Some("dstip".to_string())
    );
    assert_eq!(
        out.aggregation_labels("HLL", "grouping"),
        vec!["srcip".to_string()]
    );
    assert_eq!(
        out.aggregation_labels("HLL", "rollup"),
        Vec::<String>::new()
    );
    assert_eq!(
        out.aggregation_labels("HLL", "aggregated"),
        Vec::<String>::new()
    );
}

// ── T-value variants for SUM (range = 300 s fixed) ───────────────────────────
//
// These three tests use the same query and differ only in repetition_delay_ms (T).
// Window size = T (the repetition delay), not the query range.
// They verify cleanup scales correctly with T and that T > range is valid.

/// T = 30 s < range: window = 30, cleanup = ceil(300 / 30) = 10.
#[test]
fn temporal_sum_t30() {
    let q = "SELECT SUM(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let out = SQLController::from_yaml(&one_query_config(q, 30_000), sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 2);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("CountMinSketch"));
    assert!(out.has_aggregation_type("DeltaSetAggregator"));
    assert!(out.all_tumbling_window_sizes_eq(30_000));
    assert_eq!(
        out.aggregation_table_name("CountMinSketch"),
        Some("metrics_table".to_string())
    );
    assert_eq!(
        out.aggregation_value_column("CountMinSketch"),
        Some("cpu_usage".to_string())
    );
    let mut rollup = out.aggregation_labels("CountMinSketch", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["hostname".to_string(), "region".to_string()]);
    assert_eq!(
        out.aggregation_labels("CountMinSketch", "grouping"),
        Vec::<String>::new()
    );
    assert_eq!(
        out.aggregation_labels("CountMinSketch", "aggregated"),
        vec!["datacenter".to_string()]
    );
    assert_eq!(out.inference_cleanup_param(q), Some(10));
}

/// T = 300 s == range: covered by temporal_sum above (cleanup = 1).
///
/// T = 600 s > range (300s): a precompute window is not allowed
/// to outlive the query range it's sized for — `duration_ms >= t_repeat_ms`
/// is now an enforced invariant, so this returns `PlannerError` instead of
/// silently building a 600s window (the old behavior, when this test
/// asserted `window == 600` and `cleanup == ceil(300 / 600) == 1`).
#[test]
fn temporal_sum_t600_exceeds_duration_is_planner_error() {
    let q = "SELECT SUM(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let result = SQLController::from_yaml(&one_query_config(q, 600_000), sql_opts())
        .unwrap()
        .generate();

    assert!(matches!(result, Err(ControllerError::PlannerError(_))));
}

// ── multi-query tests ─────────────────────────────────────────────────────────

/// MIN and MAX: distinct sub_types → 2 streaming configs (one "min", one "max"), 2 inference entries.
#[test]
fn two_queries_min_and_max_produce_separate_streaming_configs() {
    let yaml = r#"
tables:
  - name: metrics_table
    time_column: time
    value_columns: [cpu_usage]
    metadata_columns: [hostname, datacenter, region]
query_groups:
  - id: 1
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        SELECT MIN(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter
  - id: 2
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        SELECT MAX(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter
aggregate_cleanup:
  policy: read_based
"#;
    let out = SQLController::from_yaml(yaml, sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 2);
    assert_eq!(out.inference_query_count(), 2);
    assert!(out.has_aggregation_type_and_sub_type("MultipleMinMax", "min"));
    assert!(out.has_aggregation_type_and_sub_type("MultipleMinMax", "max"));
}

/// Two SUM queries on different value columns: neither pair deduped (different value_column).
/// 2 × (CMS + DeltaSet) = 4 configs, 2 inference entries.
#[test]
fn two_queries_different_value_columns_produce_four_configs() {
    let yaml = r#"
tables:
  - name: metrics_table
    time_column: time
    value_columns: [cpu_usage, memory_usage]
    metadata_columns: [hostname, datacenter, region]
query_groups:
  - id: 1
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        SELECT SUM(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter
      - >-
        SELECT SUM(memory_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter
aggregate_cleanup:
  policy: read_based
"#;
    let out = SQLController::from_yaml(yaml, sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 4);
    assert_eq!(out.inference_query_count(), 2);
}

/// Identical SQL queries in separate groups are rejected as duplicates, same as PromQL.
#[test]
fn identical_queries_across_groups_return_duplicate_error() {
    let q = "SELECT SUM(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let yaml = format!(
        r#"
tables:
  - name: metrics_table
    time_column: time
    value_columns: [cpu_usage]
    metadata_columns: [hostname, datacenter, region]
query_groups:
  - id: 1
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        {q}
  - id: 2
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        {q}
aggregate_cleanup:
  policy: read_based
"#
    );
    let result = SQLController::from_yaml(&yaml, sql_opts())
        .unwrap()
        .generate();
    assert!(matches!(result, Err(ControllerError::DuplicateQuery(_))));
}

/// SUM queries with same table/column but different window sizes
/// Since they will both produce tumnbling windows of 300, we will only get 2 configs total
#[test]
fn two_queries_different_windows_are_deduped() {
    let yaml = r#"
tables:
  - name: metrics_table
    time_column: time
    value_columns: [cpu_usage]
    metadata_columns: [hostname, datacenter, region]
query_groups:
  - id: 1
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        SELECT SUM(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter
  - id: 2
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        SELECT SUM(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -600, NOW()) AND NOW() GROUP BY datacenter
aggregate_cleanup:
  policy: read_based
"#;
    let out = SQLController::from_yaml(yaml, sql_opts())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 2);
    assert_eq!(out.inference_query_count(), 2);
}

// ── output-file test ──────────────────────────────────────────────────────────

/// generate_to_dir writes both streaming_config.yaml and inference_config.yaml.
#[test]
fn generate_to_dir_writes_both_yaml_files() {
    let dir = tempfile::tempdir().unwrap();
    let q = "SELECT SUM(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate_to_dir(dir.path())
        .unwrap();
    assert!(dir.path().join("streaming_config.yaml").exists());
    assert!(dir.path().join("inference_config.yaml").exists());
    assert!(dir.path().join("logical_plan.json").exists());
    assert!(dir.path().join("backend_routes.json").exists());
}

#[test]
fn backend_execution_routes_without_maintaining_state() {
    let local = "SELECT SUM(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let backend = "SELECT datacenter, uniqExact(hostname) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let yaml = format!(
        r#"
tables:
  - name: metrics_table
    time_column: time
    value_columns: [cpu_usage]
    metadata_columns: [hostname, datacenter, region]
query_groups:
  - id: 1
    execution: maintained
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 1.0
      latency_sla: 100.0
    queries: ["{local}"]
  - id: 2
    execution: backend
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 1.0
      latency_sla: 100.0
    queries: ["{backend}"]
aggregate_cleanup:
  policy: read_based
"#
    );
    let dir = tempfile::tempdir().unwrap();
    let output = SQLController::from_yaml(&yaml, sql_opts())
        .unwrap()
        .generate_to_dir(dir.path())
        .unwrap();

    assert_eq!(output.punted_queries.len(), 1);
    assert_eq!(output.punted_queries[0].query, backend);
    assert_eq!(output.inference_query_count(), 1);

    let inference = std::fs::read_to_string(dir.path().join("inference_config.yaml")).unwrap();
    assert!(inference.contains(local));
    assert!(!inference.contains(backend));

    let routes: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("backend_routes.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(routes.as_array().unwrap().len(), 1);
    assert_eq!(routes[0]["query"], backend);
}

#[test]
fn auto_execution_routes_by_exact_set_cost_not_query_identity() {
    let grouped = "SELECT datacenter, uniqExact(hostname) AS hosts FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let compact = "SELECT uniqExact(hostname) AS hosts FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW()";
    let yaml = format!(
        r#"
tables:
  - name: metrics_table
    time_column: time
    value_columns: [cpu_usage]
    metadata_columns: [hostname, datacenter, region]
query_groups:
  - id: 41
    execution: auto
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 1.0
      latency_sla: 100.0
    queries: ["{grouped}"]
  - id: 99
    execution: auto
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 1.0
      latency_sla: 100.0
    queries: ["{compact}"]
aggregate_cleanup:
  policy: circular_buffer
"#
    );
    let mut opts = sql_opts();
    opts.workload_planner = Some(asap_planner::WorkloadPlannerOptions {
        max_cms_additive_error: Some(0.003),
        max_cms_failure_probability: Some(0.05),
        max_hll_relative_std_error: None,
        // Grouped estimate is tens of MiB; scalar estimate is only KiB.
        max_local_exact_set_state_bytes: Some(1_000_000.0),
        ..Default::default()
    });
    let output = SQLController::from_yaml(&yaml, opts)
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(output.punted_queries.len(), 1);
    assert_eq!(output.punted_queries[0].query, grouped);
    assert_eq!(output.inference_query_count(), 1);
    let bindings = output.logical_plan_json()["original_query_bindings"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0]["query_id"], "q099");
    assert_eq!(bindings[0]["original_sql"], compact);
}

#[test]
fn w5_exact_ratio_stays_local_while_longer_exact_set_routes_backend() {
    let q505 = "SELECT splitByChar(' ', as_path)[-1] AS origin_asn, \
        uniqExact(prefix) AS distinct_prefixes, count(*) AS announcement_count \
        FROM bgp.bgp_updates WHERE collector = 'rrc00' AND operation = 'A' \
        AND as_path != '' AND timestamp >= '2024-01-02 00:00:00' \
        AND timestamp < '2024-01-02 06:00:00' GROUP BY origin_asn \
        ORDER BY distinct_prefixes DESC, announcement_count DESC, origin_asn LIMIT 50";
    let q506 = "SELECT splitByChar(' ', as_path)[-1] AS origin_asn, \
        count(*) AS announcement_count, uniqExact(prefix) AS distinct_prefixes, \
        round(count(*) / greatest(uniqExact(prefix), 1), 2) AS announcements_per_prefix \
        FROM bgp.bgp_updates WHERE collector = 'rrc00' AND operation = 'A' \
        AND as_path != '' AND timestamp >= '2024-01-02 00:00:00' \
        AND timestamp < '2024-01-02 01:00:00' GROUP BY origin_asn \
        ORDER BY announcements_per_prefix DESC, announcement_count DESC, origin_asn LIMIT 50";
    let yaml = format!(
        r#"
tables:
  - name: bgp
    time_column: timestamp
    value_columns: []
    metadata_columns: [prefix, as_path, collector, operation]
query_groups:
  - id: 505
    execution: auto
    repetition_delay_ms: 900000
    controller_options:
      accuracy_sla: 1.0
      latency_sla: 100.0
    queries:
      - >-
        {q505}
  - id: 506
    execution: auto
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 1.0
      latency_sla: 100.0
    queries:
      - >-
        {q506}
aggregate_cleanup:
  policy: circular_buffer
"#
    );
    let mut opts = SQLRuntimeOptions {
        streaming_engine: StreamingEngine::Precompute,
        query_evaluation_time: Some(1_704_240_000.0),
        data_ingestion_interval_ms: 60_000,
        greedy_physical: None,
        workload_planner: None,
    };
    opts.workload_planner = Some(asap_planner::WorkloadPlannerOptions {
        max_cms_additive_error: Some(0.003),
        max_cms_failure_probability: Some(0.05),
        max_hll_relative_std_error: Some(0.01),
        max_local_exact_set_state_bytes: Some(536_870_912.0),
        ..Default::default()
    });

    let output = SQLController::from_yaml(&yaml, opts)
        .unwrap()
        .generate()
        .unwrap();
    let routed = output
        .punted_queries
        .iter()
        .map(|route| route.query.as_str())
        .collect::<Vec<_>>();

    assert_eq!(routed, vec![q505]);
    let bindings = output.logical_plan_json()["original_query_bindings"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0]["query_id"], "q506");
}

#[test]
fn w5_approx_q507_uses_heap_candidates_and_exact_payload_states() {
    let q507 = "SELECT prefix, countIf(operation = 'A') AS announcements, \
        countIf(operation = 'W') AS withdrawals, count(*) AS total_updates \
        FROM bgp.bgp_updates WHERE collector = 'rrc00' \
        AND timestamp >= '2024-01-02 00:00:00' \
        AND timestamp < '2024-01-02 06:00:00' GROUP BY prefix \
        ORDER BY total_updates DESC, prefix LIMIT 50";
    let yaml = format!(
        r#"
tables:
  - name: bgp
    time_column: timestamp
    value_columns: []
    metadata_columns: [prefix, collector, operation]
query_groups:
  - id: 507
    execution: auto
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        {q507}
sketch_parameters:
  CountMinSketchWithHeap:
    depth: 5
    width: 65536
    heap_multiplier: 4
aggregate_cleanup:
  policy: circular_buffer
"#
    );
    let mut opts = SQLRuntimeOptions {
        streaming_engine: StreamingEngine::Precompute,
        query_evaluation_time: Some(1_704_240_000.0),
        data_ingestion_interval_ms: 60_000,
        greedy_physical: None,
        workload_planner: None,
    };
    opts.workload_planner = Some(asap_planner::WorkloadPlannerOptions {
        max_cms_additive_error: Some(0.003),
        max_cms_failure_probability: Some(0.05),
        max_hll_relative_std_error: Some(0.01),
        max_local_exact_set_state_bytes: Some(536_870_912.0),
        ..Default::default()
    });

    let output = SQLController::from_yaml(&yaml, opts)
        .unwrap()
        .generate()
        .unwrap();

    assert!(output.punted_queries.is_empty());
    assert_eq!(output.inference_query_count(), 3);
    assert!(output.has_aggregation_type("CountMinSketchWithHeap"));
    assert!(output.has_aggregation_type("MultipleSum"));
    let bindings = output.logical_plan_json()["original_query_bindings"]
        .as_array()
        .unwrap();
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0]["query_id"], "q507");
}

#[test]
fn w5_q501_result_heap_does_not_share_q507_candidate_heap() {
    let q501 = "SELECT prefix, count(*) AS update_count FROM bgp.bgp_updates \
        WHERE collector = 'rrc00' AND timestamp >= '2024-01-02 00:00:00' \
        AND timestamp < '2024-01-02 01:00:00' GROUP BY prefix \
        ORDER BY update_count DESC, prefix LIMIT 50";
    let q507 = "SELECT prefix, countIf(operation = 'A') AS announcements, \
        countIf(operation = 'W') AS withdrawals, count(*) AS total_updates \
        FROM bgp.bgp_updates WHERE collector = 'rrc00' \
        AND timestamp >= '2024-01-02 00:00:00' \
        AND timestamp < '2024-01-02 06:00:00' GROUP BY prefix \
        ORDER BY total_updates DESC, prefix LIMIT 50";
    let yaml = format!(
        r#"
tables:
  - name: bgp
    time_column: timestamp
    value_columns: []
    metadata_columns: [prefix, collector, operation]
query_groups:
  - id: 501
    execution: auto
    repetition_delay_ms: 60000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        {q501}
  - id: 507
    execution: auto
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        {q507}
sketch_parameters:
  CountMinSketchWithHeap:
    depth: 5
    width: 65536
    heap_multiplier: 4
aggregate_cleanup:
  policy: circular_buffer
"#
    );
    let mut opts = SQLRuntimeOptions {
        streaming_engine: StreamingEngine::Precompute,
        query_evaluation_time: Some(1_704_240_000.0),
        data_ingestion_interval_ms: 60_000,
        greedy_physical: None,
        workload_planner: None,
    };
    opts.workload_planner = Some(asap_planner::WorkloadPlannerOptions {
        max_cms_additive_error: Some(0.003),
        max_cms_failure_probability: Some(0.05),
        max_hll_relative_std_error: Some(0.01),
        max_local_exact_set_state_bytes: Some(536_870_912.0),
        ..Default::default()
    });

    let output = SQLController::from_yaml(&yaml, opts)
        .unwrap()
        .generate()
        .unwrap();
    let inference: serde_yaml::Value =
        serde_yaml::from_str(&output.to_inference_yaml_string().unwrap()).unwrap();
    let queries = inference["queries"].as_sequence().unwrap();
    let ids_for = |needle: &str| {
        queries
            .iter()
            .find(|query| query["query"].as_str().unwrap().contains(needle))
            .unwrap()["aggregations"]
            .as_sequence()
            .unwrap()
            .iter()
            .map(|reference| reference["aggregation_id"].as_u64().unwrap())
            .collect::<std::collections::HashSet<_>>()
    };
    let q501_ids = ids_for("update_count");
    let q507_candidate_ids = ids_for("total_updates");
    assert!(q501_ids.is_disjoint(&q507_candidate_ids));

    let streaming: serde_yaml::Value =
        serde_yaml::from_str(&output.to_streaming_yaml_string().unwrap()).unwrap();
    let heaps = streaming["aggregations"]
        .as_sequence()
        .unwrap()
        .iter()
        .filter(|aggregation| {
            aggregation["aggregationType"].as_str() == Some("CountMinSketchWithHeap")
        })
        .collect::<Vec<_>>();
    assert!(heaps.iter().any(|aggregation| {
        aggregation["parameters"]["composite_candidate_only"].as_bool() == Some(true)
    }));
    let candidate_heaps = heaps
        .iter()
        .filter(|aggregation| {
            aggregation["parameters"]["composite_candidate_only"].as_bool() == Some(true)
        })
        .collect::<Vec<_>>();
    let result_heaps = heaps
        .iter()
        .filter(|aggregation| aggregation["parameters"]["composite_candidate_only"].is_null())
        .collect::<Vec<_>>();
    assert!(!candidate_heaps.is_empty());
    assert!(!result_heaps.is_empty());
    assert!(candidate_heaps
        .iter()
        .all(|aggregation| aggregation["parameters"]["width"].as_u64() == Some(16384)));
    assert!(result_heaps
        .iter()
        .all(|aggregation| aggregation["parameters"]["width"].as_u64() == Some(65536)));
}

// ── error-path tests ──────────────────────────────────────────────────────────

#[test]
fn malformed_yaml_returns_parse_error() {
    let result = SQLController::from_yaml("{ invalid yaml :", sql_opts());
    assert!(matches!(result, Err(ControllerError::YamlParse(_))));
}

#[test]
fn malformed_sql_returns_sql_parse_error() {
    let q = "NOT VALID SQL AT ALL %%%";
    let result = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate();
    assert!(matches!(result, Err(ControllerError::SqlParse(_))));
}

#[test]
fn query_referencing_unknown_table_returns_error() {
    let q = "SELECT SUM(cpu_usage) FROM nonexistent_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let result = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate();
    assert!(matches!(
        result,
        Err(ControllerError::UnknownTable(_)) | Err(ControllerError::SqlParse(_))
    ));
}

#[test]
fn query_referencing_unknown_value_column_returns_sql_parse_error() {
    let q = "SELECT SUM(nonexistent_col) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let result = SQLController::from_yaml(&one_query_config(q, 300_000), sql_opts())
        .unwrap()
        .generate();
    assert!(matches!(result, Err(ControllerError::SqlParse(_))));
}

#[test]
fn duplicate_queries_in_same_group_return_error() {
    let q = "SELECT SUM(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let yaml = format!(
        r#"
tables:
  - name: metrics_table
    time_column: time
    value_columns: [cpu_usage]
    metadata_columns: [hostname, datacenter, region]
query_groups:
  - id: 1
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        {q}
      - >-
        {q}
aggregate_cleanup:
  policy: read_based
"#
    );
    let result = SQLController::from_yaml(&yaml, sql_opts())
        .unwrap()
        .generate();
    assert!(matches!(result, Err(ControllerError::DuplicateQuery(_))));
}

#[test]
fn unknown_cleanup_policy_returns_planner_error() {
    let q = "SELECT SUM(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW() GROUP BY datacenter";
    let yaml = format!(
        r#"
tables:
  - name: metrics_table
    time_column: time
    value_columns: [cpu_usage]
    metadata_columns: [hostname, datacenter, region]
query_groups:
  - id: 1
    repetition_delay_ms: 300000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        {q}
aggregate_cleanup:
  policy: not_a_real_policy
"#
    );
    // Invalid policy is now caught at deserialization time (YamlParse) rather than at
    // generate() time (PlannerError), since the field is typed as Option<CleanupPolicy>.
    assert!(matches!(
        SQLController::from_yaml(&yaml, sql_opts()),
        Err(ControllerError::YamlParse(_))
    ));
}

/// T that is not a multiple of data_ingestion_interval_ms is invalid: sketch windows
/// must align with the ingestion cadence.
/// data_ingestion_interval_ms = 15_000, T_ms = 200_000 → 200_000 mod 15_000 ≠ 0 → PlannerError.
#[test]
fn t_not_multiple_of_data_ingestion_interval_returns_planner_error() {
    let q = "SELECT SUM(cpu_usage) FROM metrics_table WHERE time BETWEEN DATEADD(s, -200, NOW()) AND NOW() GROUP BY datacenter";
    let result = SQLController::from_yaml(&one_query_config(q, 200_000), sql_opts())
        .unwrap()
        .generate();
    assert!(matches!(result, Err(ControllerError::PlannerError(_))));
}

// ── SQL top-k (CountMinSketchWithHeap) ────────────────────────────────────────

/// COUNT … ORDER BY <alias> DESC LIMIT k → single heap-only sketch.
#[test]
fn spatial_count_topk_heap() {
    let q = "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -11, NOW()) AND DATEADD(s, -10, NOW()) \
             GROUP BY srcip ORDER BY transfer_events DESC LIMIT 10";
    let out = SQLController::from_yaml(&netflow_one_query_config(q, 1_000), sql_opts_1s_ingest())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 1);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("CountMinSketchWithHeap"));
    assert!(out.has_aggregation_type_and_sub_type("CountMinSketchWithHeap", "topk"));
    assert!(!out.has_aggregation_type("DeltaSetAggregator"));
    assert!(!out.has_aggregation_type("CountMinSketch"));
    assert!(out.all_tumbling_window_sizes_eq(1_000));
    assert_eq!(
        out.aggregation_labels("CountMinSketchWithHeap", "grouping"),
        Vec::<String>::new()
    );
    assert_eq!(
        out.aggregation_labels("CountMinSketchWithHeap", "aggregated"),
        vec!["srcip".to_string()]
    );
    let mut rollup = out.aggregation_labels("CountMinSketchWithHeap", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["dstip".to_string(), "proto".to_string()]);
    assert_eq!(
        out.aggregation_parameter("CountMinSketchWithHeap", "heapsize")
            .and_then(|v| v.as_u64()),
        Some(40)
    );
    assert_eq!(
        out.aggregation_parameter("CountMinSketchWithHeap", "count_events")
            .and_then(|v| v.as_bool()),
        Some(true)
    );
}

#[test]
fn workload_optimizer_honors_exact_topk_sla() {
    let query = "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table \
                 WHERE time BETWEEN DATEADD(s, -11, NOW()) AND DATEADD(s, -10, NOW()) \
                 GROUP BY srcip ORDER BY transfer_events DESC LIMIT 10";
    let yaml = format!(
        r#"
tables:
  - name: netflow_table
    time_column: time
    value_columns: [pkt_len]
    metadata_columns: [srcip, dstip, proto]
query_groups:
  - id: 1
    execution: auto
    repetition_delay_ms: 1000
    controller_options:
      accuracy_sla: 1.0
      latency_sla: 100.0
    queries:
      - >-
        {query}
aggregate_cleanup:
  policy: read_based
"#
    );
    let mut opts = sql_opts_1s_ingest();
    opts.workload_planner = Some(asap_planner::WorkloadPlannerOptions {
        max_cms_additive_error: Some(0.003),
        max_cms_failure_probability: Some(0.05),
        ..Default::default()
    });
    let output = SQLController::from_yaml(&yaml, opts)
        .unwrap()
        .generate()
        .unwrap();

    assert!(output.has_aggregation_type("MultipleSum"));
    assert!(!output.has_aggregation_type("CountMinSketchWithHeap"));
}

/// SUM … ORDER BY <alias> DESC LIMIT k → value-weighted heap sketch.
#[test]
fn spatial_sum_topk_heap() {
    let q = "SELECT srcip, SUM(pkt_len) AS total_bytes FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -11, NOW()) AND DATEADD(s, -10, NOW()) \
             GROUP BY srcip ORDER BY total_bytes DESC LIMIT 10";
    let out = SQLController::from_yaml(&netflow_one_query_config(q, 1_000), sql_opts_1s_ingest())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 1);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("CountMinSketchWithHeap"));
    assert!(out.has_aggregation_type_and_sub_type("CountMinSketchWithHeap", "topk"));
    assert!(!out.has_aggregation_type("DeltaSetAggregator"));
    assert!(!out.has_aggregation_type("CountMinSketch"));
    assert!(out.all_tumbling_window_sizes_eq(1_000));
    assert_eq!(
        out.aggregation_labels("CountMinSketchWithHeap", "grouping"),
        Vec::<String>::new()
    );
    assert_eq!(
        out.aggregation_labels("CountMinSketchWithHeap", "aggregated"),
        vec!["srcip".to_string()]
    );
    let mut rollup = out.aggregation_labels("CountMinSketchWithHeap", "rollup");
    rollup.sort();
    assert_eq!(rollup, vec!["dstip".to_string(), "proto".to_string()]);
    assert_eq!(
        out.aggregation_parameter("CountMinSketchWithHeap", "heapsize")
            .and_then(|v| v.as_u64()),
        Some(40)
    );
    assert_eq!(
        out.aggregation_parameter("CountMinSketchWithHeap", "count_events")
            .and_then(|v| v.as_bool()),
        Some(false)
    );
}

/// COUNT … ORDER BY <alias> DESC LIMIT k over a *multi-scrape-interval* window
/// (2s duration, 1s ingest ⇒ `QueryType::SpatioTemporal`, not `Spatial`) still
/// detects as top-k. `detect_sql_topk` (called unconditionally on any
/// non-nested query, see `planner/sql.rs`) isn't gated by `QueryType`, unlike
/// the query engine's `build_spatiotemporal_context` (issue #498) — this test
/// locks in that the planner already covers the SpatioTemporal case.
#[test]
fn spatiotemporal_count_topk_heap() {
    let q = "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -12, NOW()) AND DATEADD(s, -10, NOW()) \
             GROUP BY srcip ORDER BY transfer_events DESC LIMIT 10";
    let out = SQLController::from_yaml(&netflow_one_query_config(q, 2_000), sql_opts_1s_ingest())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 1);
    assert_eq!(out.inference_query_count(), 1);
    assert!(out.has_aggregation_type("CountMinSketchWithHeap"));
    assert!(out.has_aggregation_type_and_sub_type("CountMinSketchWithHeap", "topk"));
    assert!(!out.has_aggregation_type("DeltaSetAggregator"));
    assert!(!out.has_aggregation_type("CountMinSketch"));
    assert!(out.all_tumbling_window_sizes_eq(2_000));
    assert_eq!(
        out.aggregation_labels("CountMinSketchWithHeap", "grouping"),
        Vec::<String>::new()
    );
    assert_eq!(
        out.aggregation_labels("CountMinSketchWithHeap", "aggregated"),
        vec!["srcip".to_string()]
    );
    assert_eq!(
        out.aggregation_parameter("CountMinSketchWithHeap", "count_events")
            .and_then(|v| v.as_bool()),
        Some(true)
    );
}

/// Plain COUNT without ORDER BY / LIMIT stays on the CMS + DeltaSet path.
#[test]
fn spatial_count_without_order_by_is_not_topk() {
    let q = "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -11, NOW()) AND DATEADD(s, -10, NOW()) \
             GROUP BY srcip";
    let out = SQLController::from_yaml(&netflow_one_query_config(q, 1_000), sql_opts_1s_ingest())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 2);
    assert!(out.has_aggregation_type("CountMinSketch"));
    assert!(out.has_aggregation_type("DeltaSetAggregator"));
    assert!(!out.has_aggregation_type("CountMinSketchWithHeap"));
}

/// ORDER BY aggregate alias ASC (bottom-k) stays on the CMS + DeltaSet path.
#[test]
fn spatial_count_order_by_asc_limit_is_not_topk() {
    let q = "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -11, NOW()) AND DATEADD(s, -10, NOW()) \
             GROUP BY srcip ORDER BY transfer_events ASC LIMIT 10";
    let out = SQLController::from_yaml(&netflow_one_query_config(q, 1_000), sql_opts_1s_ingest())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 2);
    assert!(out.has_aggregation_type("CountMinSketch"));
    assert!(out.has_aggregation_type("DeltaSetAggregator"));
    assert!(!out.has_aggregation_type("CountMinSketchWithHeap"));
}

// ── sub-second precision ──────────────────────────────────────────────────────

/// data_ingestion_interval_ms = 500 (sub-second): spatial HLL with 500 ms window.
/// Validates that ms-precision plumbing works end-to-end below 1 s.
#[test]
fn sub_second_data_ingestion_interval_ms() {
    let q = "SELECT srcip, COUNT(DISTINCT dstip) AS unique_peers FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -2, NOW()) AND NOW() \
             GROUP BY srcip";
    let opts = SQLRuntimeOptions {
        streaming_engine: StreamingEngine::Arroyo,
        query_evaluation_time: Some(1_000_000.0),
        data_ingestion_interval_ms: 500,
        greedy_physical: None,
        workload_planner: None,
    };
    let out = SQLController::from_yaml(&netflow_one_query_config(q, 500), opts)
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 1);
    assert!(out.has_aggregation_type("HLL"));
    assert!(out.all_tumbling_window_sizes_eq(500));
}

#[test]
fn sql_greedy_selects_smallest_cms_meeting_accuracy_and_failure_bounds() {
    let q = "SELECT srcip, SUM(pkt_len) AS total FROM netflow_table WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY srcip";
    let opts = SQLRuntimeOptions {
        streaming_engine: StreamingEngine::Arroyo,
        query_evaluation_time: Some(1_000_000.0),
        data_ingestion_interval_ms: 1_000,
        greedy_physical: Some(asap_planner::SqlGreedyOptions {
            max_error: 0.01,
            max_failure_probability: 0.01,
        }),
        workload_planner: None,
    };
    let out = SQLController::from_yaml(&netflow_one_query_config(q, 1_000), opts)
        .unwrap()
        .generate()
        .unwrap();
    let yaml = out.to_streaming_yaml_string().unwrap();
    assert!(yaml.contains("width: 512"));
    assert!(yaml.contains("depth: 5"));
}

#[test]
fn sql_workload_greedy_emits_selection_report_and_runnable_bindings() {
    let q = "SELECT srcip, COUNT(pkt_len) AS events FROM netflow_table WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY srcip";
    let mut opts = sql_opts_1s_ingest();
    opts.workload_planner = Some(asap_planner::WorkloadPlannerOptions {
        max_cms_additive_error: Some(0.003),
        max_cms_failure_probability: Some(0.05),
        max_hll_relative_std_error: Some(0.01),
        ..Default::default()
    });
    let out = SQLController::from_yaml(&netflow_one_query_config(q, 1_000), opts)
        .unwrap()
        .generate()
        .unwrap();
    let plan = out.logical_plan_json();
    assert_eq!(plan["workload_selection"]["mode"], "greedy");
    assert_eq!(plan["workload_selection"]["requirement_count"], 1);
    assert!(
        plan["workload_selection"]["candidate_count"]
            .as_u64()
            .unwrap()
            >= 2
    );
    let inference: serde_yaml::Value =
        serde_yaml::from_str(&out.to_inference_yaml_string().unwrap()).unwrap();
    assert!(!inference["queries"][0]["aggregations"]
        .as_sequence()
        .unwrap()
        .is_empty());
}

#[test]
fn sql_workload_optimal_uses_same_candidate_model() {
    let q = "SELECT srcip, COUNT(pkt_len) AS events FROM netflow_table WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY srcip";
    let mut opts = sql_opts_1s_ingest();
    opts.workload_planner = Some(asap_planner::WorkloadPlannerOptions {
        mode: asap_planner::WorkloadPlannerMode::Optimal,
        max_cms_additive_error: Some(0.003),
        max_cms_failure_probability: Some(0.05),
        max_hll_relative_std_error: Some(0.01),
        ..Default::default()
    });
    let out = SQLController::from_yaml(&netflow_one_query_config(q, 1_000), opts)
        .unwrap()
        .generate()
        .unwrap();
    let plan = out.logical_plan_json();
    assert_eq!(plan["workload_selection"]["mode"], "optimal");
    assert_eq!(plan["workload_selection"]["requirement_count"], 1);
    assert!(!plan["workload_selection"]["selected_candidate_ids"]
        .as_array()
        .unwrap()
        .is_empty());
}

#[test]
fn experimental_serving_cost_plan_emits_one_assignment_and_runnable_binding() {
    let q = "SELECT srcip, COUNT(pkt_len) AS events FROM netflow_table WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY srcip";
    let mut opts = sql_opts_1s_ingest();
    opts.workload_planner = Some(asap_planner::WorkloadPlannerOptions {
        mode: asap_planner::WorkloadPlannerMode::Optimal,
        max_cms_additive_error: Some(0.003),
        max_cms_failure_probability: Some(0.05),
        max_hll_relative_std_error: Some(0.01),
        experimental_frequency_weighted_serving_cost: true,
        weights: asap_planner::WorkloadCostWeights {
            query_serving_cost_weight: 1e-6,
            ..Default::default()
        },
        ..Default::default()
    });
    let out = SQLController::from_yaml(&netflow_one_query_config(q, 1_000), opts)
        .unwrap()
        .generate()
        .unwrap();
    let plan = out.logical_plan_json();
    let selection = &plan["workload_selection"];
    assert_eq!(
        selection["experimental_frequency_weighted_serving_cost"],
        true
    );
    assert_eq!(selection["assignments"].as_array().unwrap().len(), 1);
    assert_eq!(
        selection["assignments"][0]["candidate"],
        selection["selected_candidate_ids"][0]
    );
    let inference: serde_yaml::Value =
        serde_yaml::from_str(&out.to_inference_yaml_string().unwrap()).unwrap();
    assert!(!inference["queries"][0]["aggregations"]
        .as_sequence()
        .unwrap()
        .is_empty());
}

#[test]
fn q116_exact_cardinality_and_members_bind_to_one_shared_set() {
    let query = "SELECT prefix, uniqExact(splitByChar(' ', as_path)[-1]) AS distinct_origins, \
                 groupArray(DISTINCT splitByChar(' ', as_path)[-1]) AS origins \
                 FROM bgp.bgp_updates WHERE collector = 'rrc00' AND operation = 'A' \
                 AND timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' \
                 GROUP BY prefix HAVING distinct_origins >= 3 \
                 ORDER BY distinct_origins DESC LIMIT 30";
    let yaml = format!(
        r#"
tables:
  - name: bgp
    time_column: timestamp
    value_columns: []
    metadata_columns: [prefix, as_path, collector, operation]
query_groups:
  - id: 1
    repetition_delay_ms: 60000
    controller_options:
      accuracy_sla: 0.95
      latency_sla: 100.0
    queries:
      - >-
        {query}
aggregate_cleanup:
  policy: no_cleanup
"#
    );
    let mut opts = SQLRuntimeOptions {
        streaming_engine: StreamingEngine::Precompute,
        query_evaluation_time: Some(1_704_240_000.0),
        data_ingestion_interval_ms: 60_000,
        greedy_physical: None,
        workload_planner: None,
    };
    opts.workload_planner = Some(asap_planner::WorkloadPlannerOptions {
        mode: asap_planner::WorkloadPlannerMode::Optimal,
        max_cms_additive_error: Some(0.003),
        max_cms_failure_probability: Some(0.05),
        // groupArray(DISTINCT) requires recoverable exact members.
        max_hll_relative_std_error: None,
        ..Default::default()
    });
    let out = SQLController::from_yaml(&yaml, opts)
        .unwrap()
        .generate()
        .unwrap();
    let plan = out.logical_plan_json();
    // One semantic exact set is materialized at the four physical levels in
    // the selected temporal hierarchy. Both output columns must borrow that
    // same state family; they must not create independent cardinality/member
    // representations.
    assert_eq!(
        plan["maintained_representations"].as_array().unwrap().len(),
        4
    );
    let binding = &plan["original_query_bindings"][0];
    assert_eq!(
        binding["expected_result_schema"],
        serde_json::json!(["prefix", "distinct_origins", "origins"])
    );
    let inputs = binding["state_inputs"].as_array().unwrap();
    assert_eq!(inputs.len(), 2);
    assert_eq!(inputs[0]["semantic_role"], "distinct_origins");
    assert_eq!(inputs[1]["semantic_role"], "origins");
    assert_eq!(inputs[0]["aggregation_ids"], inputs[1]["aggregation_ids"]);
    assert_eq!(inputs[0]["aggregation_ids"].as_array().unwrap().len(), 4);
}

/// LIMIT 0 is treated as non-top-k and uses the normal CMS + DeltaSet path.
#[test]
fn spatial_count_limit_zero_is_not_topk() {
    let q = "SELECT srcip, COUNT(pkt_len) AS transfer_events FROM netflow_table \
             WHERE time BETWEEN DATEADD(s, -11, NOW()) AND DATEADD(s, -10, NOW()) \
             GROUP BY srcip ORDER BY transfer_events DESC LIMIT 0";
    let out = SQLController::from_yaml(&netflow_one_query_config(q, 1_000), sql_opts_1s_ingest())
        .unwrap()
        .generate()
        .unwrap();

    assert_eq!(out.streaming_aggregation_count(), 2);
    assert!(out.has_aggregation_type("CountMinSketch"));
    assert!(out.has_aggregation_type("DeltaSetAggregator"));
    assert!(!out.has_aggregation_type("CountMinSketchWithHeap"));
}
