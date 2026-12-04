use bgp_enrichment::gap_seconds;
use sql_utilities::ast_matching::spatial_filter::{
    compile_filter, evaluate_predicate, SpatialPredicate,
};
use std::collections::HashMap;

// StatefulTransitionConfig now lives in asap_types so asap-planner-rs can
// construct it (from detecting the SQL pattern) and the engine can consume
// it (to drive ingest-time state tracking) without either crate depending
// on the other - see asap_types::stateful_transition for the shared
// definition and design note.
pub use asap_types::stateful_transition::StatefulTransitionConfig;

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct PartitionKey(Vec<String>);

#[derive(Debug)]
pub struct StatefulTransitionOperator {
    cfg: StatefulTransitionConfig,
    last_value: HashMap<PartitionKey, String>,
    source_predicates: Option<Vec<SpatialPredicate>>,
}

impl Default for StatefulTransitionOperator {
    fn default() -> Self {
        Self::new(StatefulTransitionConfig::default())
    }
}

impl StatefulTransitionOperator {
    pub fn new(cfg: StatefulTransitionConfig) -> Self {
        Self {
            source_predicates: compile_filter(&cfg.source_filter),
            cfg,
            last_value: HashMap::new(),
        }
    }

    /// Returns `(labels, value)` for the derived sample to emit, if any.
    /// `value` is always `1.0` in boolean-predicate mode (every emitted
    /// event just counts as one occurrence); in gap mode it's the computed
    /// `dateDiff(...)` value itself.
    pub fn process_row(&mut self, row: &HashMap<String, String>) -> Option<(String, f64)> {
        let predicates = self.source_predicates.as_ref()?;
        if !predicates.is_empty() {
            let labels = row.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            let timestamp_ms = row
                .get("timestamp")
                .and_then(|s| chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").ok())
                .map(|t| t.and_utc().timestamp_millis())
                .unwrap_or(0);
            if !predicates
                .iter()
                .all(|p| evaluate_predicate(p, &labels, timestamp_ms))
            {
                return None;
            }
        }
        let key = PartitionKey(
            self.cfg
                .partition_by
                .iter()
                .map(|col| row.get(col).cloned().unwrap_or_default())
                .collect(),
        );

        let curr = row.get(&self.cfg.state_column).cloned().unwrap_or_default();

        // Moving-window lag transitions cannot be represented by a stream of
        // globally detected changes: the first row in the requested window
        // has no predecessor even when an older row exists. In ordered-summary
        // mode every row is forwarded to a mergeable pane accumulator, which
        // reconstructs the predecessor from panes wholly inside the query
        // range. No process-global `last_value` participates in that answer.
        if self.cfg.ordered_summary {
            return Some((
                build_label_string(&self.cfg.metric_name, &self.cfg.emit_labels, row),
                1.0,
            ));
        }

        let prev = self.last_value.get(&key).cloned();
        self.last_value.insert(key, curr.clone());

        let prev = prev?;

        if let Some(unit) = &self.cfg.gap_unit {
            let gap = compute_date_diff(unit, &prev, &curr)?;
            if let Some(min_gap) = self.cfg.min_gap {
                if !(gap > min_gap) {
                    return None;
                }
            }
            let labels = build_label_string(&self.cfg.metric_name, &self.cfg.emit_labels, row);
            return Some((labels, gap));
        }

        if !eval_transition_predicate(
            &self.cfg.predicate,
            &self.cfg.previous_alias,
            &self.cfg.state_column,
            self.cfg.state_value_alias.as_deref(),
            &prev,
            &curr,
            row,
        ) {
            return None;
        }

        Some((
            build_label_string(&self.cfg.metric_name, &self.cfg.emit_labels, row),
            1.0,
        ))
    }
}

/// `dateDiff(unit, prev, curr)` for the "second"/"minute"/"hour"/"day"
/// units - the only ones a real inter-arrival-time gap needs. Both `prev`
/// and `curr` are ingest CSV timestamp strings ("%Y-%m-%d %H:%M:%S", UTC -
/// same format/timezone convention as the rest of ingest, see
/// computed_labels::parse_ingest_timestamp and spatial_filter's
/// parse_utc_datetime_ms).
fn compute_date_diff(unit: &str, prev: &str, curr: &str) -> Option<f64> {
    let diff_seconds = gap_seconds(prev, curr)?;
    match unit.to_lowercase().as_str() {
        "second" => Some(diff_seconds),
        "minute" => Some(diff_seconds / 60.0),
        "hour" => Some(diff_seconds / 3_600.0),
        "day" => Some(diff_seconds / 86_400.0),
        _ => None,
    }
}

fn build_label_string(metric: &str, labels: &[String], row: &HashMap<String, String>) -> String {
    if labels.is_empty() {
        return metric.to_string();
    }

    let mut out = String::with_capacity(64);
    out.push_str(metric);
    out.push('{');

    for (i, label) in labels.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let value = row.get(label).map(String::as_str).unwrap_or("");
        out.push_str(label);
        out.push_str("=\"");
        out.push_str(value);
        out.push('"');
    }

    out.push('}');
    out
}

fn eval_transition_predicate(
    raw: &str,
    previous_alias: &str,
    state_column: &str,
    state_value_alias: Option<&str>,
    prev: &str,
    curr: &str,
    row: &HashMap<String, String>,
) -> bool {
    // V0: support conjunctions of simple equality/inequality expressions.
    // This is generic: no BGP-specific column names or metric names.
    raw.split(" AND ")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .all(|clause| {
            eval_simple_clause(
                clause,
                previous_alias,
                state_column,
                state_value_alias,
                prev,
                curr,
                row,
            )
        })
}

fn eval_simple_clause(
    clause: &str,
    previous_alias: &str,
    state_column: &str,
    state_value_alias: Option<&str>,
    prev: &str,
    curr: &str,
    row: &HashMap<String, String>,
) -> bool {
    if let Some((lhs, rhs)) = clause.split_once("!=") {
        return resolve_value(
            lhs.trim(),
            previous_alias,
            state_column,
            state_value_alias,
            prev,
            curr,
            row,
        ) != resolve_value(
            rhs.trim(),
            previous_alias,
            state_column,
            state_value_alias,
            prev,
            curr,
            row,
        );
    }

    if let Some((lhs, rhs)) = clause.split_once("=") {
        return resolve_value(
            lhs.trim(),
            previous_alias,
            state_column,
            state_value_alias,
            prev,
            curr,
            row,
        ) == resolve_value(
            rhs.trim(),
            previous_alias,
            state_column,
            state_value_alias,
            prev,
            curr,
            row,
        );
    }

    false
}

fn resolve_value(
    expr: &str,
    previous_alias: &str,
    state_column: &str,
    state_value_alias: Option<&str>,
    prev: &str,
    curr: &str,
    row: &HashMap<String, String>,
) -> String {
    let expr = expr.trim();

    if expr == previous_alias {
        return prev.to_string();
    }

    if expr == state_column || state_value_alias.is_some_and(|a| expr == a) {
        return curr.to_string();
    }

    if expr.len() >= 2 && expr.starts_with('\'') && expr.ends_with('\'') {
        return expr[1..expr.len() - 1].to_string();
    }

    row.get(expr).cloned().unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_filter_runs_before_state_updates() {
        let mut op = StatefulTransitionOperator::new(StatefulTransitionConfig {
            source_filter:
                "collector = 'rrc00' AND operation = 'A' AND timestamp >= '2024-01-01 00:00:00'"
                    .into(),
            metric_name: "changes".into(),
            partition_by: vec!["prefix".into()],
            state_column: "as_path".into(),
            previous_alias: "prev".into(),
            predicate: "prev != as_path".into(),
            ..Default::default()
        });
        let row = |collector: &str, operation: &str, path: &str, timestamp: &str| {
            [
                ("collector", collector),
                ("operation", operation),
                ("as_path", path),
                ("prefix", "10.0.0.0/24"),
                ("timestamp", timestamp),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
        };
        assert!(op
            .process_row(&row("rrc00", "A", "old", "2023-12-31 23:59:59"))
            .is_none());
        assert!(op
            .process_row(&row("rrc00", "A", "one", "2024-01-01 00:00:00"))
            .is_none());
        assert!(op
            .process_row(&row("rrc01", "A", "other", "2024-01-01 00:00:01"))
            .is_none());
        assert!(op
            .process_row(&row("rrc00", "W", "", "2024-01-01 00:00:02"))
            .is_none());
        assert!(op
            .process_row(&row("rrc00", "A", "one", "2024-01-01 00:00:03"))
            .is_none());
        assert_eq!(
            op.process_row(&row("rrc00", "A", "two", "2024-01-01 00:00:04")),
            Some(("changes".into(), 1.0))
        );
    }

    #[test]
    fn detects_generic_transition() {
        let cfg = StatefulTransitionConfig {
            source_filter: String::new(),
            metric_name: "__derived_q11_path_changes".to_string(),
            partition_by: vec![
                "prefix".to_string(),
                "collector".to_string(),
                "peer_ip".to_string(),
            ],
            state_column: "as_path".to_string(),
            state_value_alias: None,
            previous_alias: "previous_path".to_string(),
            predicate: "previous_path != '' AND previous_path != as_path".to_string(),
            emit_labels: vec!["prefix".to_string()],
            gap_unit: None,
            min_gap: None,
            ordered_summary: false,
        };

        let mut op = StatefulTransitionOperator::new(cfg);

        let mut row1 = HashMap::new();
        row1.insert("prefix".to_string(), "1.2.3.0/24".to_string());
        row1.insert("collector".to_string(), "rrc00".to_string());
        row1.insert("peer_ip".to_string(), "peer1".to_string());
        row1.insert("as_path".to_string(), "1 2 3".to_string());

        let mut row2 = row1.clone();
        row2.insert("as_path".to_string(), "1 2 4".to_string());

        assert!(op.process_row(&row1).is_none());
        assert_eq!(
            op.process_row(&row2),
            Some((
                "__derived_q11_path_changes{prefix=\"1.2.3.0/24\"}".to_string(),
                1.0
            ))
        );
    }

    #[test]
    fn ordered_summary_emits_every_filtered_row_without_global_predecessor() {
        let mut op = StatefulTransitionOperator::new(StatefulTransitionConfig {
            source_filter: "collector = 'rrc00'".into(),
            metric_name: "ordered_changes".into(),
            partition_by: vec!["peer_ip".into(), "prefix".into()],
            state_column: "operation".into(),
            emit_labels: vec!["prefix".into(), "peer_ip".into(), "operation".into()],
            ordered_summary: true,
            ..Default::default()
        });
        let row = |collector: &str, operation: &str| {
            [
                ("collector", collector),
                ("peer_ip", "192.0.2.1"),
                ("prefix", "10.0.0.0/24"),
                ("operation", operation),
            ]
            .into_iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
        };
        assert_eq!(
            op.process_row(&row("rrc00", "A")),
            Some((
                "ordered_changes{prefix=\"10.0.0.0/24\",peer_ip=\"192.0.2.1\",operation=\"A\"}"
                    .into(),
                1.0,
            ))
        );
        assert_eq!(op.process_row(&row("rrc00", "W")).unwrap().1, 1.0);
        assert!(op.process_row(&row("rrc01", "A")).is_none());
    }

    /// q201's `splitByChar(' ', as_path)[-1] AS origin_asn` form: the
    /// parser normalizes `state_column` to the computed last-AS-path-token
    /// column (see pattern_rewrites::normalize_state_column_expr) while the
    /// query's own outer predicate refers to the current row's value by
    /// the `origin_asn` alias, not by `origin` directly - this is exactly
    /// what `state_value_alias` is for. Two peers, matching the atlas
    /// example: peer 10.0.0.1 sees two origin changes, peer 10.0.0.2 sees
    /// one.
    #[test]
    fn detects_transition_via_state_value_alias() {
        let cfg = StatefulTransitionConfig {
            source_filter: String::new(),
            metric_name: "derived_lag_transition_origin_changes".to_string(),
            partition_by: vec!["peer_ip".to_string(), "prefix".to_string()],
            state_column: "computed_token_select_as_path".to_string(),
            state_value_alias: Some("origin_asn".to_string()),
            previous_alias: "previous_origin_asn".to_string(),
            predicate: "previous_origin_asn != ''\n        AND previous_origin_asn != origin_asn"
                .to_string(),
            emit_labels: vec!["peer_ip".to_string()],
            gap_unit: None,
            min_gap: None,
            ordered_summary: false,
        };
        let mut op = StatefulTransitionOperator::new(cfg);

        let row = |peer: &str, origin: &str| {
            let mut r = HashMap::new();
            r.insert("peer_ip".to_string(), peer.to_string());
            r.insert("prefix".to_string(), "1.2.3.0/24".to_string());
            r.insert(
                "computed_token_select_as_path".to_string(),
                origin.to_string(),
            );
            r
        };

        // peer 10.0.0.1: 100 -> 200 (change) -> 200 (no change) -> 300 (change)
        assert!(op.process_row(&row("10.0.0.1", "100")).is_none());
        assert_eq!(
            op.process_row(&row("10.0.0.1", "200")),
            Some((
                "derived_lag_transition_origin_changes{peer_ip=\"10.0.0.1\"}".to_string(),
                1.0
            ))
        );
        assert!(op.process_row(&row("10.0.0.1", "200")).is_none());
        assert_eq!(
            op.process_row(&row("10.0.0.1", "300")),
            Some((
                "derived_lag_transition_origin_changes{peer_ip=\"10.0.0.1\"}".to_string(),
                1.0
            ))
        );

        // peer 10.0.0.2: 400 -> 400 (no change) -> 500 (change)
        assert!(op.process_row(&row("10.0.0.2", "400")).is_none());
        assert!(op.process_row(&row("10.0.0.2", "400")).is_none());
        assert_eq!(
            op.process_row(&row("10.0.0.2", "500")),
            Some((
                "derived_lag_transition_origin_changes{peer_ip=\"10.0.0.2\"}".to_string(),
                1.0
            ))
        );
    }
}
