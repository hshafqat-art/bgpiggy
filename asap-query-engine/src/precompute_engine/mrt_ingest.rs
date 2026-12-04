use super::derived_value::DerivedValueConfig;
use super::stateful_transition::{StatefulTransitionConfig, StatefulTransitionOperator};
use crate::drivers::ingest::prometheus_remote_write::DecodedSample;
use crate::precompute_engine::computed_labels::ComputedLabelConfig;
use crate::precompute_engine::ingest_source::{route_decoded_samples, IngestContext, IngestSource};
use crate::precompute_engine::row_expansion::{
    DerivedValueSource, LabelSource, RowExpansionConfig,
};
use crate::stores::derived_event_journal::{DerivedEvent, DerivedEventJournal, DerivedEventKey};
use asap_types::aggregation_config::AggregationConfig;
use bgpkit_parser::models::{ElemType, MetaCommunity};
use bgpkit_parser::BgpkitParser;
use chrono::{DateTime, Utc};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;
use tracing::{info, warn};

/// The fixed physical schema every MRT-sourced row exposes - see the field
/// mapping table in the MRT ingest plan for where each column comes from.
/// Unlike CSV ingest, this set isn't user-configurable: it's determined by
/// what `BgpElem` actually carries.
const PHYSICAL_LABEL_COLUMNS: &[&str] = &[
    "operation",
    "prefix",
    "peer_ip",
    "peer_asn",
    "as_path",
    "origin",
    "next_hop",
    "local_pref",
    "med",
    "communities",
    "atomic",
    "aggr_asn",
    "aggr_ip",
    "collector",
    "source_file",
];

/// The synthetic column name a `derived_value_cols` entry uses to mean
/// "the row's own event timestamp" - there's no user-configurable
/// `timestamp_col` for MRT (unlike CSV) since the time axis always comes
/// straight from `BgpElem::timestamp`.
const TIMESTAMP_COLUMN: &str = "timestamp";

const FNV64_OFFSET: u64 = 14_695_981_039_346_656_037;
const FNV64_PRIME: u64 = 1_099_511_628_211;

fn configured_prefix_sample_percent() -> Result<u8, std::io::Error> {
    let raw = std::env::var("BGP_PREFIX_SAMPLE_PERCENT").unwrap_or_else(|_| "100".to_string());
    let percent = raw.parse::<u8>().map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("BGP_PREFIX_SAMPLE_PERCENT must be an integer in [1, 100], got {raw:?}"),
        )
    })?;
    if !(1..=100).contains(&percent) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("BGP_PREFIX_SAMPLE_PERCENT must be in [1, 100], got {percent}"),
        ));
    }
    Ok(percent)
}

fn configured_prefix_expansion_factor() -> Result<u8, std::io::Error> {
    let raw = std::env::var("BGP_PREFIX_EXPANSION_FACTOR").unwrap_or_else(|_| "1".to_string());
    let factor = raw.parse::<u8>().map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("BGP_PREFIX_EXPANSION_FACTOR must be 1 or 2, got {raw:?}"),
        )
    })?;
    if !matches!(factor, 1 | 2) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("BGP_PREFIX_EXPANSION_FACTOR must be 1 or 2, got {factor}"),
        ));
    }
    Ok(factor)
}

fn stable_prefix_bucket(prefix: &str) -> u8 {
    let mut value = FNV64_OFFSET;
    for byte in prefix.as_bytes() {
        value ^= u64::from(*byte);
        value = value.wrapping_mul(FNV64_PRIME);
    }
    (value % 100) as u8
}

fn synthetic_prefix(prefix: &str) -> String {
    let mut value = FNV64_OFFSET;
    for byte in prefix.as_bytes() {
        value ^= u64::from(*byte);
        value = value.wrapping_mul(FNV64_PRIME);
    }
    format!(
        "2001:db8:{:x}:{:x}:{:x}:{:x}::/128",
        (value >> 48) & 0xffff,
        (value >> 32) & 0xffff,
        (value >> 16) & 0xffff,
        value & 0xffff,
    )
}

fn prefix_is_selected(prefix: &str, percent: u8) -> bool {
    percent == 100 || stable_prefix_bucket(prefix) < percent
}

pub struct MrtFileIngestConfig {
    pub path: String,
    pub metric_name: String,
    /// RIS/RouteViews collector name (e.g. "rrc00") - not derivable from the
    /// MRT bytes themselves, since that's a filename/URL convention rather
    /// than part of the wire format.
    pub collector: String,
    pub computed_label_cols: HashMap<String, ComputedLabelConfig>,
    pub stateful_transitions: Vec<StatefulTransitionConfig>,
    pub derived_value_cols: Vec<DerivedValueConfig>,
    pub batch_size: usize,
    pub derived_event_journal: Option<Arc<DerivedEventJournal>>,
}

pub struct MrtFileIngestSource {
    config: MrtFileIngestConfig,
}

impl MrtFileIngestSource {
    pub fn new(config: MrtFileIngestConfig) -> Self {
        Self { config }
    }
}

/// Builds the shared row-expansion config from the schema-defining fields
/// every MRT ingest source (single-file, directory) accepts identically.
/// Free-standing (not tied to `MrtFileIngestConfig`) so it can be shared
/// with `MrtDirectoryIngestSource` without either source depending on the
/// other's config type.
pub(crate) fn build_row_expansion_config(
    metric_name: &str,
    computed_label_cols: &HashMap<String, ComputedLabelConfig>,
    derived_value_cols: &[DerivedValueConfig],
) -> Result<RowExpansionConfig, Box<dyn std::error::Error + Send + Sync>> {
    let mut named_label_sources: Vec<(String, LabelSource)> = PHYSICAL_LABEL_COLUMNS
        .iter()
        .map(|name| {
            (
                name.to_string(),
                LabelSource::Physical {
                    name: name.to_string(),
                },
            )
        })
        .collect();
    for (name, rule) in computed_label_cols {
        named_label_sources.push((
            name.clone(),
            LabelSource::Computed {
                name: name.clone(),
                source_col: rule.source_col.clone(),
                rule: rule.clone(),
            },
        ));
    }
    // Alphabetical, matching CsvFileIngestSource's label ordering convention
    // (label_cols.sort()) so the rendered labels string has a consistent
    // column order regardless of ingest source.
    named_label_sources.sort_by(|a, b| a.0.cmp(&b.0));
    let label_sources = named_label_sources.into_iter().map(|(_, s)| s).collect();

    let is_known_column =
        |col: &str| col == TIMESTAMP_COLUMN || PHYSICAL_LABEL_COLUMNS.contains(&col);

    let derived_value_sources: Vec<(String, DerivedValueSource)> = derived_value_cols
        .iter()
        .map(|dv| -> Result<(String, DerivedValueSource), Box<dyn std::error::Error + Send + Sync>> {
            let source = if matches!(
                dv.kind,
                asap_types::derived_value::DerivedValueKind::ArgMax
                    | asap_types::derived_value::DerivedValueKind::ArgMin
            ) {
                if !is_known_column(&dv.source_column) {
                    return Err(std::io::Error::other(format!(
                        "source column '{}' for arg derived value '{}' is not a known MRT column",
                        dv.source_column, dv.metric_name
                    ))
                    .into());
                }
                DerivedValueSource::ArgColumn {
                    source_col: dv.source_column.clone(),
                }
            } else if dv.source_column == TIMESTAMP_COLUMN {
                DerivedValueSource::UseTimestamp
            } else if let Some(rule) = computed_label_cols.get(&dv.source_column) {
                DerivedValueSource::ComputedLabel {
                    source_col: rule.source_col.clone(),
                    rule: rule.clone(),
                }
            } else {
                if !is_known_column(&dv.source_column) {
                    return Err(std::io::Error::other(format!(
                        "source column '{}' for derived value stream '{}' is not a known MRT column",
                        dv.source_column, dv.metric_name
                    ))
                    .into());
                }
                DerivedValueSource::Column(dv.source_column.clone())
            };
            Ok((dv.metric_name.clone(), source))
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(RowExpansionConfig {
        metric_name: metric_name.to_string(),
        label_sources,
        derived_value_sources,
    })
}

/// Build the MRT row schema needed by the selected physical plan rather than
/// serializing every field present in a BGP record.  The ingest router only
/// reads columns used as grouping/aggregate labels or by a spatial filter.
/// Physical rollup labels are deliberately omitted: rollup dimensions select
/// fanout variants, but their raw values are not part of an aggregation key.
/// Computed labels are retained because their planner rules may feed grouping,
/// aggregate, or rollup positions. Over-including a column is safe, while
/// under-including one would change query semantics, so filter references are
/// detected conservatively by identifier token.
pub(crate) fn build_projected_row_expansion_config(
    metric_name: &str,
    computed_label_cols: &HashMap<String, ComputedLabelConfig>,
    derived_value_cols: &[DerivedValueConfig],
    aggregation_configs: &[Arc<AggregationConfig>],
) -> Result<RowExpansionConfig, Box<dyn std::error::Error + Send + Sync>> {
    let mut required: HashSet<String> = HashSet::new();
    for config in aggregation_configs {
        required.extend(config.grouping_labels.labels.iter().cloned());
        required.extend(config.aggregated_labels.labels.iter().cloned());
        // A physical rollup label is used only to select a fanout variant; its
        // value is not included in the grouping or aggregated key. Computed
        // labels remain below, including their source columns, so token-based
        // fanout routing continues to receive the values it needs.
        if let Some(value_column) = config.value_column.as_ref() {
            required.insert(value_column.clone());
        }
        for column in PHYSICAL_LABEL_COLUMNS {
            if config
                .spatial_filter
                .split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
                .any(|token| token == *column)
            {
                required.insert((*column).to_string());
            }
        }
    }

    let mut config =
        build_row_expansion_config(metric_name, computed_label_cols, derived_value_cols)?;
    config.label_sources.retain(|source| match source {
        LabelSource::Physical { name } => required.contains(name),
        // Computed labels are normally few, and retaining all of them keeps
        // their missing/fan-out routing contract intact. Their physical
        // source column is added separately by required_mrt_row_columns.
        LabelSource::Computed { .. } => true,
    });
    Ok(config)
}

pub(crate) fn required_mrt_row_columns(
    row_expansion_config: &RowExpansionConfig,
    stateful_transitions: &[StatefulTransitionConfig],
) -> HashSet<String> {
    let mut required = HashSet::new();
    for source in &row_expansion_config.label_sources {
        match source {
            LabelSource::Physical { name } => {
                required.insert(name.clone());
            }
            LabelSource::Computed { source_col, .. } => {
                required.insert(source_col.clone());
            }
        }
    }
    for (_, source) in &row_expansion_config.derived_value_sources {
        match source {
            DerivedValueSource::UseTimestamp => {
                required.insert(TIMESTAMP_COLUMN.to_string());
            }
            DerivedValueSource::Column(column)
            | DerivedValueSource::ArgColumn { source_col: column }
            | DerivedValueSource::ComputedLabel {
                source_col: column, ..
            } => {
                required.insert(column.clone());
            }
        }
    }
    for transition in stateful_transitions {
        required.extend(transition.partition_by.iter().cloned());
        required.extend(transition.emit_labels.iter().cloned());
        required.insert(transition.state_column.clone());
        for column in PHYSICAL_LABEL_COLUMNS {
            if transition
                .source_filter
                .split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
                .any(|token| token == *column)
            {
                required.insert((*column).to_string());
            }
        }
    }
    required
}

/// Maps one decoded `BgpElem` to the fixed physical row schema in
/// `PHYSICAL_LABEL_COLUMNS`, per the MRT ingest plan's field-mapping table.
fn build_row_from_elem(
    elem: &bgpkit_parser::models::BgpElem,
    collector: &str,
    source_file: &str,
    required: &HashSet<String>,
) -> HashMap<String, String> {
    let wants = |name: &str| required.contains(name);
    let mut row: HashMap<String, String> = HashMap::with_capacity(required.len());
    if wants("operation") {
        row.insert(
            "operation".to_string(),
            match elem.elem_type {
                ElemType::ANNOUNCE => "A",
                ElemType::WITHDRAW => "W",
            }
            .to_string(),
        );
    }
    if wants("prefix") {
        row.insert("prefix".to_string(), elem.prefix.prefix.to_string());
    }
    if wants("peer_ip") {
        row.insert("peer_ip".to_string(), elem.peer_ip.to_string());
    }
    if wants("peer_asn") {
        row.insert("peer_asn".to_string(), elem.peer_asn.to_string());
    }
    if wants("as_path") {
        row.insert(
            "as_path".to_string(),
            elem.as_path
                .as_ref()
                .map(|path| path.to_string())
                .unwrap_or_default(),
        );
    }
    if wants("origin") {
        // Raw BGP ORIGIN attribute, not the final ASN in AS_PATH.
        row.insert(
            "origin".to_string(),
            elem.origin
                .map(|origin| origin.to_string())
                .unwrap_or_default(),
        );
    }
    if wants("next_hop") {
        row.insert(
            "next_hop".to_string(),
            elem.next_hop.map(|hop| hop.to_string()).unwrap_or_default(),
        );
    }
    if wants("local_pref") {
        row.insert(
            "local_pref".to_string(),
            elem.local_pref
                .map(|value| value.to_string())
                .unwrap_or_default(),
        );
    }
    if wants("med") {
        row.insert("med".to_string(), elem.med.unwrap_or(0).to_string());
    }
    if wants("communities") {
        row.insert(
            "communities".to_string(),
            elem.communities
                .as_ref()
                .map(|communities| {
                    communities
                        .iter()
                        .filter(|community| matches!(community, MetaCommunity::Plain(_)))
                        .map(|community| community.to_string())
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .unwrap_or_default(),
        );
    }
    if wants("atomic") {
        row.insert(
            "atomic".to_string(),
            if elem.atomic { "1" } else { "0" }.to_string(),
        );
    }
    if wants("aggr_asn") {
        row.insert(
            "aggr_asn".to_string(),
            elem.aggr_asn.map(|asn| asn.to_string()).unwrap_or_default(),
        );
    }
    if wants("aggr_ip") {
        row.insert(
            "aggr_ip".to_string(),
            elem.aggr_ip.map(|ip| ip.to_string()).unwrap_or_default(),
        );
    }
    if wants("collector") {
        row.insert("collector".to_string(), collector.to_string());
    }
    if wants("source_file") {
        row.insert("source_file".to_string(), source_file.to_string());
    }
    // Not in PHYSICAL_LABEL_COLUMNS (not a selectable label) - only present so
    // computed labels sourced from "timestamp" (date_bucket, hour_of_day,
    // day_of_week, week_start_bucket, five_minute_bucket) can resolve it the
    // same way CSV ingest's row map does, since those read a formatted string
    // via parse_ingest_timestamp rather than the numeric timestamp_ms passed
    // separately to expand_row_to_samples.
    if wants(TIMESTAMP_COLUMN) {
        let formatted_timestamp = DateTime::<Utc>::from_timestamp(
            elem.timestamp.trunc() as i64,
            ((elem.timestamp.fract()) * 1_000_000_000.0) as u32,
        )
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_default();
        row.insert(TIMESTAMP_COLUMN.to_string(), formatted_timestamp);
    }
    row
}

/// Parses one MRT file end to end and sends its samples over `tx`, batched.
/// Blocking - must be called from within `spawn_blocking`. Shared by
/// `MrtFileIngestSource` (one known file) and `MrtDirectoryIngestSource`
/// (one call per file discovered in the watched directory), so a single
/// file's ingest behavior - including the log-and-skip malformed-record
/// policy - can't drift between the two.
pub(crate) fn ingest_one_mrt_file_blocking(
    path: &str,
    collector: &str,
    row_expansion_config: &RowExpansionConfig,
    stateful_transitions: &[StatefulTransitionConfig],
    batch_size: usize,
    journal: Option<Arc<DerivedEventJournal>>,
    tx: &tokio::sync::mpsc::Sender<Vec<DecodedSample>>,
) -> Result<(u64, u64), Box<dyn std::error::Error + Send + Sync>> {
    let required_row_columns = required_mrt_row_columns(row_expansion_config, stateful_transitions);
    let mut stateful_ops: Vec<StatefulTransitionOperator> = stateful_transitions
        .iter()
        .cloned()
        .map(StatefulTransitionOperator::new)
        .collect();
    ingest_one_mrt_file_blocking_with_ops(
        path,
        collector,
        row_expansion_config,
        &mut stateful_ops,
        &required_row_columns,
        batch_size,
        journal,
        tx,
    )
}

/// Variant used by chronological directory ingestion.  Keeping these
/// operators alive across file boundaries preserves the predecessor for each
/// partition; resetting them per five-minute MRT file incorrectly treats the
/// first observation in every file as a first-ever event.
pub(crate) fn ingest_one_mrt_file_blocking_with_ops(
    path: &str,
    collector: &str,
    row_expansion_config: &RowExpansionConfig,
    stateful_ops: &mut [StatefulTransitionOperator],
    required_row_columns: &HashSet<String>,
    batch_size: usize,
    journal: Option<Arc<DerivedEventJournal>>,
    tx: &tokio::sync::mpsc::Sender<Vec<DecodedSample>>,
) -> Result<(u64, u64), Box<dyn std::error::Error + Send + Sync>> {
    let parser = BgpkitParser::new(path)?;
    let prefix_sample_percent = configured_prefix_sample_percent()?;
    let prefix_expansion_factor = configured_prefix_expansion_factor()?;

    let mut batch: Vec<DecodedSample> = Vec::with_capacity(batch_size);
    let mut elem_count: u64 = 0;
    let mut error_count: u64 = 0;
    let mut filtered_count: u64 = 0;

    for result in parser.into_fallible_elem_iter() {
        let elem = match result {
            Ok(elem) => elem,
            Err(e) => {
                // MRT files are long-running collector dumps that
                // realistically contain occasional corrupt records;
                // abort-on-error (as CSV ingest does) would lose an entire
                // multi-GB file to one bad record. Log and keep going
                // instead.
                warn!("Skipping malformed MRT record in {}: {}", path, e);
                error_count += 1;
                continue;
            }
        };

        let prefix = elem.prefix.prefix.to_string();
        if !prefix_is_selected(&prefix, prefix_sample_percent) {
            filtered_count += 1;
            continue;
        }

        let timestamp_ms = (elem.timestamp * 1000.0).round() as i64;

        let base_row = build_row_from_elem(&elem, collector, path, required_row_columns);
        let mut rows = Vec::with_capacity(usize::from(prefix_expansion_factor));
        rows.push(base_row);
        if prefix_expansion_factor == 2 {
            let mut expanded = rows[0].clone();
            expanded.insert("prefix".to_string(), synthetic_prefix(&prefix));
            rows.push(expanded);
        }

        for mut row in rows {
            // Stateful operators may reference a planner-generated computed
            // column (for example the final AS_PATH token used by q201).  Row
            // expansion computes those labels for emitted samples, but the
            // transition operator consumes the row map directly.  Materialize
            // every single-valued computed label into that map before applying
            // transitions so both consumers observe the same derived value.
            if !stateful_ops.is_empty() {
                for source in &row_expansion_config.label_sources {
                    if let LabelSource::Computed {
                        name,
                        source_col,
                        rule,
                    } = source
                    {
                        let raw = row.get(source_col).map(String::as_str).unwrap_or("");
                        if let Ok(values) =
                            crate::precompute_engine::computed_labels::compute_label_values(
                                rule, raw,
                            )
                        {
                            if values.len() == 1 {
                                row.insert(name.clone(), values[0].clone());
                            }
                        }
                    }
                }
            }

            let row_samples = super::row_expansion::persist_and_expand(
                row_expansion_config,
                &row,
                timestamp_ms,
                1.0,
                journal.as_deref(),
            )
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                std::io::Error::other(e).into()
            })?;

            for sample in row_samples {
                batch.push(sample);

                if batch.len() >= batch_size {
                    let send_batch = std::mem::replace(&mut batch, Vec::with_capacity(batch_size));
                    if tx.blocking_send(send_batch).is_err() {
                        return Ok((elem_count, error_count));
                    }
                }
            }

            for op in stateful_ops.iter_mut() {
                if let Some((labels, value)) = op.process_row(&row) {
                    if let Some(j) = &journal {
                        let mut fields = serde_json::Map::new();
                        fields.insert("labels".into(), serde_json::json!(labels));
                        fields.insert("value".into(), serde_json::json!(value));
                        j.append(&DerivedEvent {
                            key: DerivedEventKey {
                                operator: "stateful_transition".into(),
                                source_filter: "".into(),
                                schema: "decoded_sample_v1".into(),
                                version: 1,
                            },
                            timestamp_ms,
                            fields,
                        })?;
                    }
                    batch.push(DecodedSample {
                        labels,
                        timestamp_ms,
                        value,
                        arg_value: None,
                    });

                    if batch.len() >= batch_size {
                        let send_batch =
                            std::mem::replace(&mut batch, Vec::with_capacity(batch_size));
                        if tx.blocking_send(send_batch).is_err() {
                            return Ok((elem_count, error_count));
                        }
                    }
                }
            }

            elem_count += 1;
        }
    }

    if !batch.is_empty() {
        let _ = tx.blocking_send(batch);
    }

    if prefix_sample_percent < 100 {
        info!(
            path,
            prefix_sample_percent,
            kept_records = elem_count,
            filtered_records = filtered_count,
            "Applied deterministic prefix sampling"
        );
    }
    if prefix_expansion_factor > 1 {
        info!(
            path,
            prefix_expansion_factor,
            emitted_records = elem_count,
            "Applied deterministic prefix-cardinality expansion"
        );
    }

    Ok((elem_count, error_count))
}

#[async_trait::async_trait]
impl IngestSource for MrtFileIngestSource {
    async fn run(
        self: Box<Self>,
        ctx: IngestContext,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let config = self.config;
        let journal_for_completion = config.derived_event_journal.clone();
        let row_expansion_config = build_row_expansion_config(
            &config.metric_name,
            &config.computed_label_cols,
            &config.derived_value_cols,
        )?;
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<DecodedSample>>(8);

        let reader_handle = tokio::task::spawn_blocking(move || {
            ingest_one_mrt_file_blocking(
                &config.path,
                &config.collector,
                &row_expansion_config,
                &config.stateful_transitions,
                config.batch_size,
                config.derived_event_journal.clone(),
                &tx,
            )
        });

        let mut total_samples: u64 = 0;
        while let Some(batch) = rx.recv().await {
            total_samples += batch.len() as u64;
            route_decoded_samples(&ctx, batch, Instant::now()).await?;
        }

        let (elems, errors) = reader_handle.await??;
        info!(
            "MRT ingest complete: {} elements ingested, {} malformed records skipped, {} samples routed",
            elems, errors, total_samples
        );

        // MRT precompute must explicitly flush after all batches are routed,
        // same as CsvFileIngestSource - otherwise the final active windows
        // may not be materialized before worker shutdown.
        ctx.router.broadcast_flush().await?;
        if let Some(journal) = &journal_for_completion {
            journal.flush_sync()?;
        }
        ctx.router.broadcast_shutdown().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_types::enums::WindowType;
    use bgpkit_parser::models::{
        AsPath, BgpElem, Community, LargeCommunity, NetworkPrefix, Origin,
    };
    use promql_utilities::data_model::KeyByLabelNames;
    use promql_utilities::query_logics::enums::AggregationType;
    use std::collections::HashMap;
    use std::net::IpAddr;
    use std::str::FromStr;

    fn all_row_columns() -> HashSet<String> {
        PHYSICAL_LABEL_COLUMNS
            .iter()
            .map(|column| (*column).to_string())
            .chain(std::iter::once(TIMESTAMP_COLUMN.to_string()))
            .collect()
    }

    #[test]
    fn stable_prefix_sampling_matches_the_shared_python_contract() {
        assert_eq!(stable_prefix_bucket("10.0.0.0/8"), 73);
        assert_eq!(stable_prefix_bucket("198.51.100.0/24"), 15);
        assert_eq!(stable_prefix_bucket("2001:db8::/32"), 0);
        assert_eq!(stable_prefix_bucket("2607:ff00:b00::/40"), 63);

        assert!(!prefix_is_selected("10.0.0.0/8", 50));
        assert!(prefix_is_selected("198.51.100.0/24", 25));
        assert!(prefix_is_selected("198.51.100.0/24", 50));
        assert!(prefix_is_selected("10.0.0.0/8", 100));
    }

    #[test]
    fn synthetic_prefix_mapping_matches_the_shared_python_contract() {
        assert_eq!(
            synthetic_prefix("193.0.0.0/21"),
            "2001:db8:eecc:d4bb:60f9:74e2::/128"
        );
        assert_eq!(
            synthetic_prefix("2404:aac0::/32"),
            "2001:db8:a0c6:1cf8:217f:4ff6::/128"
        );
        assert_ne!(
            synthetic_prefix("193.0.0.0/21"),
            synthetic_prefix("198.51.100.0/24")
        );
    }

    #[test]
    fn announce_element_maps_to_expected_row() {
        let elem = BgpElem {
            timestamp: 1_700_000_000.5,
            elem_type: ElemType::ANNOUNCE,
            peer_ip: IpAddr::from_str("192.0.2.1").unwrap(),
            peer_asn: 65000.into(),
            prefix: NetworkPrefix::from_str("10.0.0.0/8").unwrap(),
            next_hop: Some(IpAddr::from_str("192.0.2.254").unwrap()),
            as_path: Some(AsPath::from_sequence([65000u32, 65001, 65002])),
            origin_asns: Some(vec![65002.into()]),
            origin: Some(Origin::IGP),
            local_pref: Some(100),
            med: Some(50),
            atomic: false,
            ..Default::default()
        };

        let row = build_row_from_elem(
            &elem,
            "rrc00",
            "updates.20240101.0000.bz2",
            &all_row_columns(),
        );

        assert_eq!(row.get("operation").unwrap(), "A");
        assert_eq!(row.get("prefix").unwrap(), "10.0.0.0/8");
        assert_eq!(row.get("peer_ip").unwrap(), "192.0.2.1");
        assert_eq!(row.get("peer_asn").unwrap(), "65000");
        assert_eq!(row.get("as_path").unwrap(), "65000 65001 65002");
        assert_eq!(row.get("origin").unwrap(), "IGP");
        assert_eq!(row.get("next_hop").unwrap(), "192.0.2.254");
        assert_eq!(row.get("local_pref").unwrap(), "100");
        assert_eq!(row.get("med").unwrap(), "50");
        assert_eq!(row.get("atomic").unwrap(), "0");
        assert_eq!(row.get("aggr_asn").unwrap(), "");
        assert_eq!(row.get("aggr_ip").unwrap(), "");
        assert_eq!(row.get("collector").unwrap(), "rrc00");
        assert_eq!(row.get("source_file").unwrap(), "updates.20240101.0000.bz2");
    }

    #[test]
    fn withdraw_element_has_empty_path_attributes() {
        let elem = BgpElem {
            elem_type: ElemType::WITHDRAW,
            prefix: NetworkPrefix::from_str("198.51.100.0/24").unwrap(),
            next_hop: None,
            as_path: None,
            origin_asns: None,
            ..Default::default()
        };

        let row = build_row_from_elem(&elem, "rrc00", "w.bz2", &all_row_columns());

        assert_eq!(row.get("operation").unwrap(), "W");
        assert_eq!(row.get("prefix").unwrap(), "198.51.100.0/24");
        assert_eq!(row.get("as_path").unwrap(), "");
        assert_eq!(row.get("origin").unwrap(), "");
        assert_eq!(row.get("next_hop").unwrap(), "");
        assert_eq!(row.get("med").unwrap(), "0");
    }

    #[test]
    fn communities_column_matches_bgpdump_standard_community_semantics() {
        let elem = BgpElem {
            elem_type: ElemType::ANNOUNCE,
            prefix: NetworkPrefix::from_str("203.0.113.0/24").unwrap(),
            communities: Some(vec![
                MetaCommunity::Plain(Community::Custom(64512u32.into(), 100)),
                MetaCommunity::Large(LargeCommunity::new(64512, [200, 300])),
            ]),
            ..Default::default()
        };

        let row = build_row_from_elem(&elem, "rrc00", "w.bz2", &all_row_columns());
        assert_eq!(row.get("communities").unwrap(), "64512:100");
    }

    #[test]
    fn projected_row_only_formats_requested_columns() {
        let elem = BgpElem {
            timestamp: 1_700_000_000.0,
            elem_type: ElemType::ANNOUNCE,
            peer_ip: IpAddr::from_str("192.0.2.1").unwrap(),
            peer_asn: 65000.into(),
            prefix: NetworkPrefix::from_str("10.0.0.0/8").unwrap(),
            as_path: Some(AsPath::from_sequence([65000u32, 65001, 65002])),
            ..Default::default()
        };
        let required = HashSet::from(["prefix".to_string(), "collector".to_string()]);

        let row = build_row_from_elem(&elem, "rrc00", "w.bz2", &required);

        assert_eq!(row.len(), 2);
        assert_eq!(row.get("prefix").unwrap(), "10.0.0.0/8");
        assert_eq!(row.get("collector").unwrap(), "rrc00");
        assert!(!row.contains_key("as_path"));
        assert!(!row.contains_key(TIMESTAMP_COLUMN));
    }

    #[test]
    fn projected_schema_omits_physical_rollups_but_keeps_computed_sources() {
        let computed_label_cols = HashMap::from([(
            "origin_as".to_string(),
            ComputedLabelConfig {
                r#type: "token_select".to_string(),
                source_col: "as_path".to_string(),
                select: Some("last".to_string()),
                ..Default::default()
            },
        )]);
        let aggregation = Arc::new(AggregationConfig {
            aggregation_id: 1,
            aggregation_type: AggregationType::MultipleSum,
            aggregation_sub_type: String::new(),
            parameters: HashMap::new(),
            grouping_labels: KeyByLabelNames::new(vec!["peer_asn".to_string()]),
            aggregated_labels: KeyByLabelNames::new(vec!["origin_as".to_string()]),
            rollup_labels: KeyByLabelNames::new(vec![
                "as_path".to_string(),
                "communities".to_string(),
                "local_pref".to_string(),
            ]),
            original_yaml: String::new(),
            window_size_ms: 60_000,
            slide_interval_ms: 60_000,
            window_type: WindowType::Tumbling,
            offset_ms: 0,
            spatial_filter: "collector = 'rrc00'".to_string(),
            spatial_filter_normalized: "collector = 'rrc00'".to_string(),
            metric: "bgp_updates".to_string(),
            num_aggregates_to_retain: None,
            read_count_threshold: None,
            table_name: Some("bgp.bgp_updates".to_string()),
            value_column: None,
        });

        let projected = build_projected_row_expansion_config(
            "bgp_updates",
            &computed_label_cols,
            &[],
            &[aggregation],
        )
        .unwrap();

        let physical_labels: HashSet<&str> = projected
            .label_sources
            .iter()
            .filter_map(|source| match source {
                LabelSource::Physical { name } => Some(name.as_str()),
                LabelSource::Computed { .. } => None,
            })
            .collect();
        assert_eq!(physical_labels, HashSet::from(["collector", "peer_asn"]));
        assert!(projected.label_sources.iter().any(|source| matches!(
            source,
            LabelSource::Computed {
                name,
                source_col,
                ..
            } if name == "origin_as" && source_col == "as_path"
        )));

        let required_columns = required_mrt_row_columns(&projected, &[]);
        assert!(required_columns.contains("as_path"));
        assert!(required_columns.contains("collector"));
        assert!(required_columns.contains("peer_asn"));
        assert!(!required_columns.contains("communities"));
        assert!(!required_columns.contains("local_pref"));
    }
}
