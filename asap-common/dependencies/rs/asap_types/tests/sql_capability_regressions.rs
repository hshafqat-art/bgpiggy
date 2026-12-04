use asap_types::aggregation_config::AggregationConfig;
use asap_types::capability_matching::{find_compatible_aggregation, spatial_filter_compatible};
use asap_types::enums::WindowType;
use asap_types::query_requirements::QueryRequirements;
use promql_utilities::data_model::KeyByLabelNames;
use promql_utilities::query_logics::enums::{AggregationType, Statistic};
use sql_utilities::ast_matching::pattern_rewrites::{
    build_lag_transition_surrogate, parse_lag_transition_query,
};
use std::collections::HashMap;

fn config(id: u64, ty: AggregationType, labels: &[&str]) -> AggregationConfig {
    AggregationConfig {
        aggregation_id: id,
        aggregation_type: ty,
        aggregation_sub_type: String::new(),
        parameters: HashMap::new(),
        grouping_labels: KeyByLabelNames::empty(),
        aggregated_labels: KeyByLabelNames::new(labels.iter().map(|s| s.to_string()).collect()),
        rollup_labels: KeyByLabelNames::empty(),
        original_yaml: String::new(),
        window_size_ms: 1000,
        slide_interval_ms: 1000,
        window_type: WindowType::Tumbling,
        offset_ms: 0,
        spatial_filter: String::new(),
        spatial_filter_normalized: String::new(),
        metric: "bgp_updates.value".into(),
        num_aggregates_to_retain: None,
        read_count_threshold: None,
        table_name: None,
        value_column: None,
    }
}

#[test]
fn filtered_sql_must_not_use_global_summary() {
    assert!(
        !spatial_filter_compatible("", "collector = 'rrc00'"),
        "SQL execution supplies no residual spatial filter, so a global summary is unsafe"
    );
}

#[test]
fn topk_must_retain_requested_dimension() {
    // SQL build_query_requirements_sql uses empty labels for every top-k,
    // including GROUP BY prefix. Only peer_asn summaries exist here.
    let configs = HashMap::from([
        (
            1,
            config(1, AggregationType::CountMinSketchWithHeap, &["peer_asn"]),
        ),
        (2, config(2, AggregationType::SetAggregator, &["peer_asn"])),
    ]);
    let req = QueryRequirements {
        metric: "bgp_updates.value".into(),
        statistics: vec![Statistic::Topk],
        data_range_ms: 1000,
        grouping_labels: KeyByLabelNames::empty(),
        spatial_filter_normalized: String::new(),
        topk_count_events: Some(true),
        topk_labels: Some(KeyByLabelNames::new(vec!["prefix".into()])),
        allow_unfiltered_summary: false,
    };
    assert!(
        find_compatible_aggregation(&configs, &req).is_none(),
        "a prefix top-k must not match peer_asn summaries"
    );
}

#[test]
fn paired_keys_must_contain_value_dimension() {
    let configs = HashMap::from([
        (1, config(1, AggregationType::CountMinSketch, &["prefix"])),
        (2, config(2, AggregationType::SetAggregator, &["peer_asn"])),
    ]);
    let req = QueryRequirements {
        metric: "bgp_updates.value".into(),
        statistics: vec![Statistic::Count],
        data_range_ms: 1000,
        grouping_labels: KeyByLabelNames::new(vec!["prefix".into()]),
        spatial_filter_normalized: String::new(),
        topk_count_events: None,
        topk_labels: None,
        allow_unfiltered_summary: false,
    };
    assert!(
        find_compatible_aggregation(&configs, &req).is_none(),
        "prefix counters cannot be enumerated by a peer_asn key tracker"
    );
}

#[test]
fn lag_rewrite_must_preserve_source_filter() {
    let query =
        "SELECT prefix, countIf(previous_path != '' AND previous_path != as_path) AS changes \
        FROM (SELECT prefix, as_path, lagInFrame(as_path) OVER \
        (PARTITION BY prefix, collector, peer_ip ORDER BY timestamp) AS previous_path \
        FROM bgp.bgp_updates WHERE collector = 'rrc00' \
        AND timestamp >= '2024-01-01 00:00:00' AND timestamp < '2024-01-02 00:00:00') \
        GROUP BY prefix ORDER BY changes DESC LIMIT 100";
    let first = parse_lag_transition_query(query).expect("recognized lag query");
    let other = parse_lag_transition_query(&query.replace("rrc00", "rrc01")).unwrap();
    assert_ne!(
        build_lag_transition_surrogate(&first),
        build_lag_transition_surrogate(&other),
        "different source populations collapsed into an identical derived stream and query"
    );
}

#[test]
fn compatible_key_superset_is_selected_after_incompatible_candidate() {
    let mut value = config(1, AggregationType::CountMinSketch, &["prefix"]);
    value.spatial_filter_normalized = "collector = 'rrc00'".into();
    let wrong = config(2, AggregationType::SetAggregator, &["prefix"]);
    let mut right = config(3, AggregationType::SetAggregator, &["prefix", "peer_asn"]);
    right.spatial_filter_normalized = value.spatial_filter_normalized.clone();
    let req = QueryRequirements {
        metric: value.metric.clone(),
        statistics: vec![Statistic::Count],
        data_range_ms: 1000,
        grouping_labels: KeyByLabelNames::new(vec!["prefix".into()]),
        spatial_filter_normalized: value.spatial_filter_normalized.clone(),
        topk_count_events: None,
        topk_labels: None,
        allow_unfiltered_summary: false,
    };
    let mut configs = HashMap::from([(1, value), (2, wrong), (3, right)]);
    assert_eq!(
        find_compatible_aggregation(&configs, &req)
            .unwrap()
            .aggregation_id_for_key,
        3
    );
    configs.get_mut(&3).unwrap().offset_ms = 100;
    assert!(find_compatible_aggregation(&configs, &req).is_none());
}

#[test]
fn residual_filter_permission_is_explicit() {
    let configs = HashMap::from([(1, config(1, AggregationType::Sum, &[]))]);
    let mut req = QueryRequirements {
        metric: "bgp_updates.value".into(),
        statistics: vec![Statistic::Sum],
        data_range_ms: 1000,
        grouping_labels: KeyByLabelNames::empty(),
        spatial_filter_normalized: "collector = 'rrc00'".into(),
        topk_count_events: None,
        topk_labels: None,
        allow_unfiltered_summary: false,
    };
    assert!(find_compatible_aggregation(&configs, &req).is_none());
    req.allow_unfiltered_summary = true;
    assert!(find_compatible_aggregation(&configs, &req).is_some());
}

#[test]
fn lag_cte_retains_filter_and_rejects_unsupported_relational_layers() {
    let query = "WITH events AS (SELECT prefix, as_path, lagInFrame(as_path) OVER \
        (PARTITION BY prefix ORDER BY timestamp) AS previous_path FROM bgp.bgp_updates \
        WHERE collector = 'rrc00' AND timestamp >= '2024-01-01 00:00:00' \
        AND timestamp < '2024-01-02 00:00:00') \
        SELECT prefix, countIf(previous_path != as_path) AS changes FROM events \
        GROUP BY prefix ORDER BY changes DESC LIMIT 100";
    let parsed = parse_lag_transition_query(query).unwrap();
    assert!(parsed.source_filter.contains("collector = 'rrc00'"));
    assert!(parsed
        .source_filter
        .contains("timestamp >= '2024-01-01 00:00:00'"));
    assert_ne!(
        parsed.derived_metric(),
        parse_lag_transition_query(
            &query.replace("previous_path != as_path", "previous_path = as_path")
        )
        .unwrap()
        .derived_metric()
    );
    assert!(parse_lag_transition_query(
        &query.replace("FROM events", "FROM events WHERE prefix = 'x'")
    )
    .is_none());
    assert!(parse_lag_transition_query(
        &query.replace("collector = 'rrc00'", "unsupported(collector) = 'rrc00'")
    )
    .is_none());
    assert!(parse_lag_transition_query(
        &query.replace("lagInFrame(as_path)", "lagInFrame(as_path, 2)")
    )
    .is_none());
}
