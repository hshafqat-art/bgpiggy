use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggregationReference {
    pub aggregation_id: u64,
    /// When present, this reference is one level of a mergeable temporal
    /// hierarchy. References with the same temporal_group are alternative,
    /// non-overlapping sources for one semantic aggregate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temporal_group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temporal_level_ms: Option<u64>,
    /// For circular_buffer policy: keep this many most recent aggregates
    #[serde(skip_serializing_if = "Option::is_none")]
    pub num_aggregates_to_retain: Option<u64>,
    /// For read_based policy: remove aggregate after this many reads
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_count_threshold: Option<u64>,
}

impl AggregationReference {
    pub fn new(aggregation_id: u64, num_aggregates_to_retain: Option<u64>) -> Self {
        Self {
            aggregation_id,
            temporal_group: None,
            temporal_level_ms: None,
            num_aggregates_to_retain,
            read_count_threshold: None,
        }
    }

    pub fn with_read_count_threshold(
        aggregation_id: u64,
        read_count_threshold: Option<u64>,
    ) -> Self {
        Self {
            aggregation_id,
            temporal_group: None,
            temporal_level_ms: None,
            num_aggregates_to_retain: None,
            read_count_threshold,
        }
    }

    pub fn with_temporal_level(
        mut self,
        temporal_group: impl Into<String>,
        temporal_level_ms: u64,
    ) -> Self {
        self.temporal_group = Some(temporal_group.into());
        self.temporal_level_ms = Some(temporal_level_ms);
        self
    }
}
