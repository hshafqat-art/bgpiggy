use serde::{Deserialize, Serialize};

/// Config for a stateful transition operator: remembers the last value of
/// `state_column` per `partition_by` key and emits a derived event into
/// `metric_name` when `predicate` (comparing the remembered previous value
/// to the current row) holds. This is how patterns like ClickHouse's
/// `lagInFrame(col) OVER (PARTITION BY ... ORDER BY timestamp)` get lowered
/// into something the precompute engine's ordinary aggregators can count,
/// without the planner or query engine ever needing to understand window
/// functions.
///
/// Shared between asap-planner-rs (which detects the SQL pattern and emits
/// this config into streaming_config.yaml) and asap-query-engine (which
/// reads it back out to drive the ingest-time operator). Previously these
/// were two disconnected things: the engine had this struct privately and
/// nothing ever auto-populated it, so it had to be hand-written per query.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct StatefulTransitionConfig {
    /// Inner source WHERE, evaluated before updating remembered state.
    /// Empty for legacy configurations with no source restriction.
    pub source_filter: String,
    /// Generated metric name for the derived event stream.
    /// Example: derived_lag_transition_path_changes
    pub metric_name: String,

    /// Columns that define independent state machines.
    /// Example: [prefix, collector, peer_ip]
    pub partition_by: Vec<String>,

    /// Column whose previous value is remembered.
    /// Example: as_path
    pub state_column: String,

    /// Alias used by the SQL query for the previous value.
    /// Example: previous_path
    pub previous_alias: String,

    /// Set only when the query refers to the CURRENT row's state value in
    /// `predicate` by a SELECT-list alias rather than by `state_column`
    /// itself - e.g. `splitByChar(' ', as_path)[-1] AS origin_asn` selected
    /// alongside `lagInFrame(splitByChar(' ', as_path)[-1]) OVER (...)`,
    /// where `state_column` normalizes to the physical `origin` column but
    /// the predicate says `... != origin_asn`. `None` means the predicate
    /// refers to the current value by `state_column` directly.
    pub state_value_alias: Option<String>,

    /// Raw predicate from countIf(...).
    /// V0 supports AND of simple comparisons:
    ///   previous_alias != ''
    ///   previous_alias != state_column (or state_value_alias, if set)
    ///   previous_alias = 'literal'
    ///   previous_alias != 'literal'
    pub predicate: String,

    /// Labels to put on emitted derived samples.
    /// Usually this is the outer GROUP BY list.
    /// Empty means global aggregate.
    pub emit_labels: Vec<String>,

    /// When set, this operator emits a NUMERIC derived value instead of a
    /// boolean-triggered event: `dateDiff(<unit>, previous state_column,
    /// current state_column)`, in this ClickHouse dateDiff unit name
    /// ("second", "minute", ...). Lowers `dateDiff('second',
    /// lagInFrame(timestamp) OVER (PARTITION BY ... ORDER BY timestamp),
    /// timestamp) AS gap` - the "gap between consecutive rows" shape - the
    /// same way the boolean mode above lowers `countIf(previous_x != x)`.
    /// `predicate`/`previous_alias` are unused in this mode; every row with
    /// a remembered previous value emits (subject to `min_gap`), rather
    /// than only rows where a predicate holds.
    pub gap_unit: Option<String>,

    /// Only emit when `gap_unit` is set AND the computed gap is strictly
    /// greater than this value (e.g. `Some(0.0)` folds a `WHERE gap > 0`
    /// filter into ingest-time emission). `None` means always emit once a
    /// previous value exists.
    pub min_gap: Option<f64>,

    /// Emit every source row into an exact ordered-transition accumulator
    /// instead of emitting only rows whose predecessor satisfies `predicate`.
    /// The accumulator reconstructs the predecessor inside the requested
    /// window by merging pane summaries, so moving-window boundaries remain
    /// exact. The emitted labels are supplied by `emit_labels` and include
    /// the partition labels followed by `state_column`.
    pub ordered_summary: bool,
}
