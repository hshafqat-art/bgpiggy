//! BGPSketch's reusable BGP enrichment/operator library.
//!
//! Operators turn decoded BGP rows into observations that summary operators
//! can maintain. They are deliberately independent of ClickHouse, DataFusion,
//! and the query engine so planner and runtime code can share the same
//! semantics.

use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};

/// Extract the final AS-path token (the origin ASN in the normalized path).
pub fn origin_asn(as_path: &str) -> Option<&str> {
    as_path.split_whitespace().last()
}

/// Emit every AS-path token in order.
pub fn path_tokens(as_path: &str) -> impl Iterator<Item = &str> {
    as_path.split_whitespace()
}

/// Emit adjacent AS-path edges.
pub fn path_edges(as_path: &str) -> Vec<(&str, &str)> {
    let tokens: Vec<_> = as_path.split_whitespace().collect();
    tokens.windows(2).map(|pair| (pair[0], pair[1])).collect()
}

/// Number of AS-path tokens.
pub fn path_length(as_path: &str) -> usize {
    as_path.split_whitespace().count()
}

/// Fixed-width event-time bucket.
pub fn time_bucket(timestamp_ms: i64, bucket_ms: u64) -> Option<u64> {
    if bucket_ms == 0 || timestamp_ms < 0 {
        return None;
    }
    Some((timestamp_ms as u64 / bucket_ms) * bucket_ms)
}

/// State key used by history-dependent operators.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RouteKey(pub Vec<String>);

/// Stateful path-change detector. The first observation for a key establishes
/// state and emits nothing; subsequent differing paths emit one event.
#[derive(Debug, Default)]
pub struct PathChangeDetector {
    last_path: std::collections::HashMap<RouteKey, String>,
}

impl PathChangeDetector {
    pub fn observe(&mut self, key: RouteKey, path: impl Into<String>) -> bool {
        let path = path.into();
        let changed = self.last_path.get(&key).is_some_and(|old| old != &path);
        self.last_path.insert(key, path);
        changed
    }
}

/// Stateful inter-arrival gap operator.
#[derive(Debug, Default)]
pub struct InterArrivalGap {
    last_timestamp: std::collections::HashMap<RouteKey, i64>,
}

impl InterArrivalGap {
    pub fn observe(&mut self, key: RouteKey, timestamp_ms: i64) -> Option<i64> {
        let previous = self.last_timestamp.insert(key, timestamp_ms);
        previous.map(|old| timestamp_ms - old)
    }
}

/// Parse a ClickHouse-style ingest timestamp and compute a gap in seconds.
pub fn gap_seconds(previous: &str, current: &str) -> Option<f64> {
    let parse = |s: &str| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").ok();
    Some((parse(current)? - parse(previous)?).num_milliseconds() as f64 / 1000.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_and_expands_paths() {
        assert_eq!(origin_asn("64500 64501 64502"), Some("64502"));
        assert_eq!(
            path_tokens("64500 64501").collect::<Vec<_>>(),
            vec!["64500", "64501"]
        );
        assert_eq!(
            path_edges("64500 64501 64502"),
            vec![("64500", "64501"), ("64501", "64502")]
        );
        assert_eq!(path_length("64500 64501 64502"), 3);
    }

    #[test]
    fn stateful_operators_emit_after_first_observation() {
        let key = RouteKey(vec!["rrc00".into(), "10.0.0.0/24".into()]);
        let mut changes = PathChangeDetector::default();
        assert!(!changes.observe(key.clone(), "1 2"));
        assert!(changes.observe(key.clone(), "1 3"));
        let mut gaps = InterArrivalGap::default();
        assert_eq!(gaps.observe(key.clone(), 1_000), None);
        assert_eq!(gaps.observe(key, 4_000), Some(3_000));
    }
}
