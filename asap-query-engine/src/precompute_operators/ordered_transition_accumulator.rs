use crate::data_model::{AggregateCore, AggregationType, KeyByLabelValues, SerializableToSink};
use promql_utilities::query_logics::enums::Statistic;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

/// One endpoint in the SQL ordering used by `lagInFrame`.
///
/// q510 orders by `(timestamp, operation)`, so the state value is also the
/// deterministic tie-breaker for rows sharing a timestamp.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct OrderedTransitionEndpoint {
    pub timestamp_ms: i64,
    pub state: String,
}

/// Mergeable summary for one lag partition inside one physical pane.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderedTransitionSummary {
    pub first: OrderedTransitionEndpoint,
    pub last: OrderedTransitionEndpoint,
    pub transitions: u64,
}

impl OrderedTransitionSummary {
    fn from_events(mut events: Vec<OrderedTransitionEndpoint>) -> Option<Self> {
        events.sort_unstable();
        let first = events.first()?.clone();
        let last = events.last()?.clone();
        let transitions = events
            .windows(2)
            .filter(|pair| !pair[0].state.is_empty() && pair[0].state != pair[1].state)
            .count() as u64;
        Some(Self {
            first,
            last,
            transitions,
        })
    }
}

/// Exact ordered-transition state. The outer store key is the query's GROUP
/// BY label (prefix for q510); this map contains the remaining lag partitions
/// (peer_ip for q510). Merging adjacent pane accumulators reconstructs only
/// transitions whose predecessor is inside the requested range.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OrderedTransitionAccumulator {
    /// Pane-local segments per lag partition. Keep segments separate while
    /// accumulators merge because the store may reduce panes in any order.
    /// Collapsing two non-adjacent panes would invent a boundary transition
    /// that cannot be undone when the missing middle pane arrives later.
    pub partitions: HashMap<KeyByLabelValues, Vec<OrderedTransitionSummary>>,
}

impl OrderedTransitionAccumulator {
    pub fn from_events(events: HashMap<KeyByLabelValues, Vec<OrderedTransitionEndpoint>>) -> Self {
        let partitions = events
            .into_iter()
            .filter_map(|(key, events)| {
                OrderedTransitionSummary::from_events(events).map(|summary| (key, vec![summary]))
            })
            .collect();
        Self { partitions }
    }

    pub fn total_transitions(&self) -> u64 {
        self.partitions
            .values()
            .map(|segments| {
                let mut ordered = segments.iter().collect::<Vec<_>>();
                ordered.sort_unstable_by(|left, right| left.first.cmp(&right.first));
                let internal = ordered
                    .iter()
                    .map(|summary| summary.transitions)
                    .sum::<u64>();
                let boundaries = ordered
                    .windows(2)
                    .filter(|pair| {
                        !pair[0].last.state.is_empty() && pair[0].last.state != pair[1].first.state
                    })
                    .count() as u64;
                internal + boundaries
            })
            .sum()
    }

    pub fn deserialize_from_bytes(buffer: &[u8]) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(bincode::deserialize(buffer)?)
    }
}

impl SerializableToSink for OrderedTransitionAccumulator {
    fn serialize_to_json(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    fn serialize_to_bytes(&self) -> Vec<u8> {
        bincode::serialize(self).unwrap_or_default()
    }
}

impl AggregateCore for OrderedTransitionAccumulator {
    fn clone_boxed_core(&self) -> Box<dyn AggregateCore> {
        Box::new(self.clone())
    }

    fn type_name(&self) -> &'static str {
        "OrderedTransitionAccumulator"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn merge_with(
        &self,
        other: &dyn AggregateCore,
    ) -> Result<Box<dyn AggregateCore>, Box<dyn std::error::Error + Send + Sync>> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or("Cannot merge a non-transition accumulator into ordered transitions")?;
        let mut merged = self.clone();
        for (key, right_segments) in &other.partitions {
            merged
                .partitions
                .entry(key.clone())
                .or_default()
                .extend(right_segments.iter().cloned());
        }
        Ok(Box::new(merged))
    }

    fn get_accumulator_type(&self) -> AggregationType {
        AggregationType::OrderedTransition
    }

    fn get_keys(&self) -> Option<Vec<KeyByLabelValues>> {
        None
    }

    fn query_statistic(
        &self,
        statistic: Statistic,
        _key: &Option<KeyByLabelValues>,
        _query_kwargs: &HashMap<String, String>,
    ) -> Result<f64, Box<dyn std::error::Error + Send + Sync>> {
        match statistic {
            Statistic::Count | Statistic::Topk | Statistic::Sum => {
                Ok(self.total_transitions() as f64)
            }
            other => Err(format!("OrderedTransitionAccumulator does not support {other:?}").into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(peer: &str) -> KeyByLabelValues {
        KeyByLabelValues::new_with_labels(vec![peer.to_string()])
    }

    fn pane(peer: &str, events: &[(i64, &str)]) -> OrderedTransitionAccumulator {
        OrderedTransitionAccumulator::from_events(HashMap::from([(
            key(peer),
            events
                .iter()
                .map(|(timestamp_ms, state)| OrderedTransitionEndpoint {
                    timestamp_ms: *timestamp_ms,
                    state: (*state).to_string(),
                })
                .collect(),
        )]))
    }

    #[test]
    fn merge_counts_internal_and_cross_pane_transitions() {
        let first = pane("peer-a", &[(2, "W"), (1, "A"), (3, "W")]);
        assert_eq!(first.total_transitions(), 1);
        let second = pane("peer-a", &[(4, "A"), (5, "W")]);
        let merged = first.merge_with(&second).unwrap();
        let merged = merged
            .as_any()
            .downcast_ref::<OrderedTransitionAccumulator>()
            .unwrap();
        assert_eq!(merged.total_transitions(), 3);
    }

    #[test]
    fn requested_window_does_not_import_predecessor_from_older_pane() {
        let outside = pane("peer-a", &[(1, "A")]);
        let inside = pane("peer-a", &[(2, "W"), (3, "A")]);
        assert_eq!(inside.total_transitions(), 1);
        let with_outside = outside.merge_with(&inside).unwrap();
        let with_outside = with_outside
            .as_any()
            .downcast_ref::<OrderedTransitionAccumulator>()
            .unwrap();
        assert_eq!(with_outside.total_transitions(), 2);
    }

    #[test]
    fn out_of_order_pane_merges_do_not_invent_nonadjacent_boundaries() {
        let first = pane("peer-a", &[(1, "A")]);
        let middle = pane("peer-a", &[(2, "A")]);
        let last = pane("peer-a", &[(3, "W")]);

        // A tree reduction is allowed to combine nonadjacent stored panes
        // before it encounters the pane between them.
        let nonadjacent = first.merge_with(&last).unwrap();
        let merged = nonadjacent.merge_with(&middle).unwrap();
        let merged = merged
            .as_any()
            .downcast_ref::<OrderedTransitionAccumulator>()
            .unwrap();
        assert_eq!(merged.total_transitions(), 1);
    }

    #[test]
    fn equal_timestamps_use_state_as_deterministic_tiebreaker() {
        let summary = pane("peer-a", &[(1, "W"), (1, "A"), (2, "W")]);
        assert_eq!(summary.total_transitions(), 1);
    }
}
