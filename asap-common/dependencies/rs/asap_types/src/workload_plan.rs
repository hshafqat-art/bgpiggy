//! Stable planning vocabulary shared by the planner, runtime, and persisted
//! plan metadata.  The first implementation remains rule based; these types
//! make representation and durability explicit policy dimensions.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RepresentationKind {
    Intermediate,
    ExactAggregate,
    ApproximateSketch,
    Stateful,
    Recompute,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DurabilityPolicy {
    /// Retain state only in the running process.
    MemoryOnly,
    /// Persist state and derived observations to a local durable directory.
    LocalDisk,
    /// Persist to an external durable state backend.
    External,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecoveryPolicy {
    ReplayLiveInput,
    BackfillArchive,
    RestoreCheckpoint,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistencePolicy {
    pub durability: DurabilityPolicy,
    pub recovery: RecoveryPolicy,
    /// Retain derived observations in addition to summaries when enabled.
    pub retain_intermediate: bool,
    /// Retain exact/stateful material alongside approximate summaries when enabled.
    pub retain_exact_state: bool,
}

/// A workload-level reusable derived representation. Entries are
/// deduplicated by the planner's semantic identity rather than query ID.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct DerivedRepresentation {
    pub name: String,
    pub operator: String,
    pub source_columns: Vec<String>,
    pub source_filter: String,
    pub schema: String,
    pub version: u32,
    pub fanout: bool,
    #[serde(default)]
    pub stateful: bool,
    #[serde(default = "default_derived_retention_policy")]
    pub retention_policy: String,
    pub consumers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct MaintainedRepresentation {
    pub aggregation_id: u64,
    pub representation: String,
    pub statistic: String,
    pub source_filter: String,
    pub grouping_labels: Vec<String>,
    pub retention_policy: String,
}

fn default_derived_retention_policy() -> String {
    "derived_journal_when_enabled".into()
}

impl Default for PersistencePolicy {
    fn default() -> Self {
        Self {
            durability: DurabilityPolicy::LocalDisk,
            recovery: RecoveryPolicy::RestoreCheckpoint,
            retain_intermediate: true,
            retain_exact_state: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkloadPlanMetadata {
    pub planner_version: String,
    pub representation_policy: String,
    pub persistence: PersistencePolicy,
    /// Union of derived representations needed by the complete workload.
    #[serde(default)]
    pub derived_representations: Vec<DerivedRepresentation>,
    /// Maintained summaries/sketches selected by the fixed rule-based policy.
    #[serde(default)]
    pub maintained_representations: Vec<MaintainedRepresentation>,
}

impl Default for WorkloadPlanMetadata {
    fn default() -> Self {
        Self {
            planner_version: "rule-based-v1".into(),
            representation_policy: "fixed-statistic-mapping".into(),
            persistence: PersistencePolicy::default(),
            derived_representations: Vec::new(),
            maintained_representations: Vec::new(),
        }
    }
}

impl WorkloadPlanMetadata {
    pub fn add_derived_representation(&mut self, representation: DerivedRepresentation) {
        if let Some(existing) = self.derived_representations.iter_mut().find(|r| {
            r.name == representation.name
                && r.operator == representation.operator
                && r.source_columns == representation.source_columns
                && r.source_filter == representation.source_filter
                && r.schema == representation.schema
                && r.version == representation.version
                && r.stateful == representation.stateful
                && r.retention_policy == representation.retention_policy
        }) {
            for consumer in representation.consumers {
                if !existing.consumers.contains(&consumer) {
                    existing.consumers.push(consumer);
                }
            }
        } else {
            self.derived_representations.push(representation);
        }
    }

    pub fn add_maintained_representation(&mut self, representation: MaintainedRepresentation) {
        if !self.maintained_representations.iter().any(|r| {
            r.aggregation_id == representation.aggregation_id
                && r.representation == representation.representation
                && r.statistic == representation.statistic
                && r.source_filter == representation.source_filter
                && r.grouping_labels == representation.grouping_labels
                && r.retention_policy == representation.retention_policy
        }) {
            self.maintained_representations.push(representation);
        }
    }
}
