use crate::drivers::ingest::prometheus_remote_write::DecodedSample;
use crate::precompute_engine::computed_labels::{compute_label_values, ComputedLabelConfig};
use crate::precompute_engine::worker::stable_string_hash_as_exact_f64;
use std::collections::HashMap;

pub fn operator_key(rule: &ComputedLabelConfig) -> String {
    serde_json::to_string(rule).expect("serializable computed rule")
}

fn cached_values(
    rule: &ComputedLabelConfig,
    raw: &str,
    cache: &HashMap<String, Vec<String>>,
) -> Result<Vec<String>, String> {
    if cache.is_empty() {
        return compute_label_values(rule, raw);
    }
    match cache.get(&operator_key(rule)) {
        Some(values) => Ok(values.clone()),
        None => compute_label_values(rule, raw),
    }
}

/// One durable row retains source context and independent fanout arrays.
/// Arrays avoid multiplying unrelated fanouts into a Cartesian product.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MaterializedRow {
    pub metric: String,
    pub timestamp_ms: i64,
    pub event_value: f64,
    pub columns: HashMap<String, String>,
    pub computed: HashMap<String, Vec<String>>,
    pub derived_columns: HashMap<String, Vec<String>>,
}

fn compute_cached_values(
    config: &RowExpansionConfig,
    row: &HashMap<String, String>,
) -> Result<HashMap<String, Vec<String>>, String> {
    let mut computed = HashMap::new();
    let rules = config
        .label_sources
        .iter()
        .filter_map(|s| match s {
            LabelSource::Computed { rule, .. } => Some(rule),
            _ => None,
        })
        .chain(
            config
                .derived_value_sources
                .iter()
                .filter_map(|(_, s)| match s {
                    DerivedValueSource::ComputedLabel { rule, .. } => Some(rule),
                    _ => None,
                }),
        );
    for rule in rules {
        let key = operator_key(rule);
        if !computed.contains_key(&key) {
            computed.insert(
                key,
                compute_label_values(
                    rule,
                    row.get(&rule.source_col).map(String::as_str).unwrap_or(""),
                )?,
            );
        }
    }
    Ok(computed)
}

pub fn materialize(
    config: &RowExpansionConfig,
    row: &HashMap<String, String>,
    timestamp_ms: i64,
    event_value: f64,
) -> Result<MaterializedRow, String> {
    let computed = compute_cached_values(config, row)?;
    let derived_columns = config
        .label_sources
        .iter()
        .filter_map(|source| match source {
            LabelSource::Computed { name, rule, .. } => {
                Some((name.clone(), computed[&operator_key(rule)].clone()))
            }
            _ => None,
        })
        .collect();
    Ok(MaterializedRow {
        metric: config.metric_name.clone(),
        timestamp_ms,
        event_value,
        columns: row.clone(),
        computed,
        derived_columns,
    })
}

pub fn persist_and_expand(
    config: &RowExpansionConfig,
    row: &HashMap<String, String>,
    timestamp_ms: i64,
    value: f64,
    journal: Option<&crate::DerivedEventJournal>,
) -> Result<Vec<DecodedSample>, String> {
    if let Some(journal) = journal {
        let materialized = materialize(config, row, timestamp_ms, value)?;
        let fields = serde_json::to_value(&materialized)
            .map_err(|e| e.to_string())?
            .as_object()
            .unwrap()
            .clone();
        journal
            .append(&crate::DerivedEvent {
                key: crate::DerivedEventKey {
                    operator: config.metric_name.clone(),
                    source_filter: String::new(),
                    schema: "materialized_row_v1".into(),
                    version: 1,
                },
                timestamp_ms,
                fields,
            })
            .map_err(|e| e.to_string())?;
        return expand_cached(config, row, timestamp_ms, value, &materialized.computed);
    }

    // The durable row owns a full copy of every source column and a
    // JSON-addressable computed-value cache. Constructing either when
    // persistence is disabled cloned strings and serialized every derivation
    // rule on every input record only to discard both immediately. Normal
    // streaming runs expand directly from the projected row.
    expand_row_to_samples(config, row, timestamp_ms, value)
}

/// One label to attach to every sample built from a row. `Physical` reads the
/// value straight from the row under `name` (a label always named after its
/// own source column); `Computed` derives one-or-more values from
/// `source_col` via `rule`, fanning a single row into multiple samples when
/// the rule yields more than one value (e.g. `token_explode`).
#[derive(Clone)]
pub enum LabelSource {
    Physical {
        name: String,
    },
    Computed {
        name: String,
        source_col: String,
        rule: ComputedLabelConfig,
    },
}

/// Where a derived-value stream's numeric payload comes from for a given row.
/// Mirrors `LabelSource` but for `DerivedValueConfig` entries - see that
/// type's doc comment for why derived values are re-emitted as independent
/// samples under their own metric name rather than reusing the row's main
/// value.
#[derive(Clone)]
pub enum DerivedValueSource {
    /// The source column is the table's own time column - the value is
    /// already parsed into `timestamp_ms`, so it's reused directly rather
    /// than re-parsed from the row as a plain f64 (which would fail outright
    /// for a DateTime string like "2024-01-03 00:00:00").
    UseTimestamp,
    /// Parse this raw row column as f64.
    Column(String),
    /// `source_col` names a `computed_label_cols` rule rather than a raw
    /// column - the value fed to the accumulator is the computed label's own
    /// (string) value, parsed as f64.
    ComputedLabel {
        source_col: String,
        rule: ComputedLabelConfig,
    },
    /// argMax/argMin: the sample's numeric value is always the row's own
    /// timestamp (the comparison key), and `source_col` names the raw column
    /// whose *string* value rides along as `arg_value` - see
    /// `DecodedSample`'s doc comment.
    ArgColumn { source_col: String },
}

#[derive(Clone)]
pub struct RowExpansionConfig {
    pub metric_name: String,
    pub label_sources: Vec<LabelSource>,
    pub derived_value_sources: Vec<(String, DerivedValueSource)>,
}

/// Expand one row into the samples it produces: any derived-value streams
/// registered on this config, followed by the row's own main-value sample(s)
/// (one per label combination, when a computed label fans a single row into
/// several). Returns an empty vec (not an error) when a computed label
/// required for the label set is missing and its rule says to skip.
pub fn expand_row_to_samples(
    config: &RowExpansionConfig,
    row: &HashMap<String, String>,
    timestamp_ms: i64,
    event_value: f64,
) -> Result<Vec<DecodedSample>, String> {
    expand_cached(config, row, timestamp_ms, event_value, &HashMap::new())
}

pub fn expand_cached(
    config: &RowExpansionConfig,
    row: &HashMap<String, String>,
    timestamp_ms: i64,
    event_value: f64,
    cache: &HashMap<String, Vec<String>>,
) -> Result<Vec<DecodedSample>, String> {
    let label_strings = match expand_label_strings(config, row, cache)? {
        Some(labels) => labels,
        None => return Ok(Vec::new()),
    };

    let mut samples =
        Vec::with_capacity(label_strings.len() * (config.derived_value_sources.len() + 1));

    for (derived_metric_name, source) in &config.derived_value_sources {
        let (derived_value, derived_arg_value): (Option<f64>, Option<String>) = match source {
            DerivedValueSource::UseTimestamp => (Some(timestamp_ms as f64), None),
            DerivedValueSource::Column(col) => (
                // A derived-value column isn't always numeric (peer_ip,
                // prefix - CIDR/IP strings that can never parse as f64):
                // parsing genuinely numeric columns (origin ASNs, med, ...)
                // stays exact, but a non-numeric column previously failed
                // to parse silently, dropping every sample for it (a
                // uniqExact(peer_ip)/uniqExact(prefix) style query would
                // then just have no data ever, indistinguishable from a
                // capability-matching gap). Falls back to the same stable
                // hash surrogate `resolve_sample_value` in worker.rs
                // already uses for this exact "non-numeric value column
                // feeding an HLL/cardinality accumulator" case - only
                // distinctness matters there, so a deterministic hash is a
                // correct substitute, not merely a permissive one.
                row.get(col).and_then(|s| {
                    s.parse::<f64>()
                        .ok()
                        .or(Some(stable_string_hash_as_exact_f64(s)))
                }),
                None,
            ),
            DerivedValueSource::ComputedLabel { source_col, rule } => {
                let raw_value = row.get(source_col).map(|s| s.as_str()).unwrap_or("");
                let v = cached_values(rule, raw_value, cache)
                    .ok()
                    .and_then(|values| values.into_iter().next())
                    .and_then(|v| {
                        // Most computed labels are already numeric strings
                        // (token_select ASNs, split_length/string_length
                        // counts, hour_of_day, day_of_week). date_bucket is
                        // the one exception - a "YYYY-MM-DD" string, since
                        // that's also its correct GROUP BY display value - so
                        // a failed f64 parse falls back to that specific
                        // format rather than being treated as missing.
                        v.parse::<f64>()
                            .ok()
                            .or_else(|| {
                                chrono::NaiveDate::parse_from_str(&v, "%Y-%m-%d")
                                    .ok()
                                    .and_then(|d| d.and_hms_opt(0, 0, 0))
                                    .map(|dt| dt.and_utc().timestamp_millis() as f64)
                            })
                            .or_else(|| Some(stable_string_hash_as_exact_f64(&v)))
                    });
                (v, None)
            }
            DerivedValueSource::ArgColumn { source_col } => {
                let raw_value = row
                    .get(source_col)
                    .map(|s| s.as_str())
                    .unwrap_or("")
                    .to_string();
                (Some(timestamp_ms as f64), Some(raw_value))
            }
        };
        let Some(derived_value) = derived_value else {
            continue;
        };
        for labels in &label_strings {
            let derived_labels = format!(
                "{}{}",
                derived_metric_name,
                &labels[config.metric_name.len()..]
            );
            samples.push(DecodedSample {
                labels: derived_labels,
                timestamp_ms,
                value: derived_value,
                arg_value: derived_arg_value.clone(),
            });
        }
    }

    for labels in label_strings {
        samples.push(DecodedSample {
            labels,
            timestamp_ms,
            value: event_value,
            arg_value: None,
        });
    }

    Ok(samples)
}

/// Is this computed-label rule type capable of producing more than one
/// value from a single row? Exhaustively true for exactly these two (every
/// other rule in `compute_label_values` always returns 0 or 1 value) -
/// checked directly against every match arm there, not inferred.
fn is_fanout_rule(rule: &ComputedLabelConfig) -> bool {
    matches!(rule.r#type.as_str(), "token_explode" | "token_pair_explode")
}

/// One position in a row's label-string template: either a value fixed for
/// the whole row, or a slot filled in per fan-out variant (see below).
enum Slot {
    Fixed(String),
    Fanout(usize),
}

/// Expands a row into every label-string it produces, WITHOUT cross-joining
/// independent fan-out dimensions. `label_sources` is one shared list merged
/// across every query registered against this table (see
/// `build_row_expansion_config`), so two unrelated queries' fan-out labels -
/// e.g. `as_edge` (token_pair_explode, from an AS-path edge-extraction
/// query) and `asn` (token_explode, from a full-path-listing query) - can
/// both be present at once despite never being needed together by any single
/// aggregation. Cross-joining them (the original behavior) produced their
/// cartesian product per row - a 5-hop path became 4 edges x 5 tokens = 20
/// samples instead of the 4 + 5 = 9 each dimension actually needs - and
/// silently corrupted every *other* registered aggregation on this table
/// too: a plain, ungrouped count (whose `grouping_labels` don't reference
/// either fan-out label) matched every one of those 20 duplicate samples for
/// what should have been one real row, inflating its count by roughly the
/// product of the fan-out sizes.
///
/// Instead: one "representative" variant per row with every fan-out label
/// held at "" (the value a plain/physically-grouped aggregation's
/// `grouping_labels` never asks for, so it only ever matches this variant -
/// see `sample_matches_fanout_labels` in ingest_source.rs, the other half of
/// this fix), plus one additional variant per (fan-out dimension, one of its
/// real values), with every *other* fan-out label likewise held at "". Each
/// fan-out-grouped aggregation only matches variants carrying a real value
/// for the one label it groups by.
fn expand_label_strings(
    config: &RowExpansionConfig,
    row: &HashMap<String, String>,
    cache: &HashMap<String, Vec<String>>,
) -> Result<Option<Vec<String>>, String> {
    if config.label_sources.is_empty() {
        return Ok(Some(vec![config.metric_name.clone()]));
    }

    let mut template: Vec<(&str, Slot)> = Vec::with_capacity(config.label_sources.len());
    let mut fanout_values: Vec<Vec<String>> = Vec::new();

    for source in &config.label_sources {
        match source {
            LabelSource::Physical { name } => {
                let value = row.get(name).map(|s| s.as_str()).unwrap_or("").to_string();
                template.push((name.as_str(), Slot::Fixed(value)));
            }

            LabelSource::Computed {
                name,
                source_col,
                rule,
            } => {
                let raw_value = row.get(source_col).map(|s| s.as_str()).unwrap_or("");
                let mut values = cached_values(rule, raw_value, cache)?;

                if is_fanout_rule(rule) {
                    // An empty fan-out item is not a real derived member.
                    // In particular, withdrawals have an empty AS path;
                    // token_explode may represent that as `[""]`. Emitting
                    // it would duplicate the all-empty representative sample,
                    // causing every non-fanout state to count the row twice.
                    values.retain(|value| !value.is_empty());
                    // Empty here just means this dimension contributes no
                    // variant for this row (e.g. a single-hop AS-path has no
                    // edges) - unlike a missing non-fanout value, that never
                    // implies the row itself, or any other dimension,
                    // should be dropped.
                    let idx = fanout_values.len();
                    fanout_values.push(values);
                    template.push((name.as_str(), Slot::Fanout(idx)));
                    continue;
                }

                if values.is_empty() {
                    // Label sources are merged across the whole workload.
                    // A value can therefore be missing for an unrelated
                    // derivation (for example IPv6 has no IPv4 `supernet`),
                    // which must not drop the row for every other state.
                    // Render the missing derived label as empty; routing
                    // rejects that sample only for configs that actually
                    // reference this computed label.
                    values.push(String::new());
                }
                // Exhaustively true for every non-fanout rule type (see
                // is_fanout_rule's doc comment) - never a silent cross-join.
                template.push((
                    name.as_str(),
                    Slot::Fixed(values.into_iter().next().unwrap()),
                ));
            }
        }
    }

    let render = |fanout_override: Option<(usize, &str)>| -> String {
        let mut s = String::with_capacity(64);
        s.push_str(&config.metric_name);
        s.push('{');
        for (i, (name, slot)) in template.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(name);
            s.push_str("=\"");
            match slot {
                Slot::Fixed(v) => s.push_str(v),
                Slot::Fanout(idx) => {
                    let v = fanout_override
                        .filter(|(o, _)| o == idx)
                        .map(|(_, v)| v)
                        .unwrap_or("");
                    s.push_str(v);
                }
            }
            s.push('"');
        }
        s.push('}');
        s
    };

    let mut out = Vec::with_capacity(1 + fanout_values.iter().map(Vec::len).sum::<usize>());
    out.push(render(None));
    for (idx, values) in fanout_values.iter().enumerate() {
        for value in values {
            out.push(render(Some((idx, value.as_str()))));
        }
    }

    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persisted_edges_feed_new_summary_without_path_recomputation() {
        let rule = ComputedLabelConfig {
            r#type: "token_pair_explode".into(),
            source_col: "as_path".into(),
            ..Default::default()
        };
        let config = RowExpansionConfig {
            metric_name: "bgp".into(),
            label_sources: vec![
                LabelSource::Physical {
                    name: "prefix".into(),
                },
                LabelSource::Computed {
                    name: "edge".into(),
                    source_col: "as_path".into(),
                    rule,
                },
            ],
            derived_value_sources: vec![],
        };
        let input = row(&[("as_path", "1 2 3"), ("prefix", "8.8.8.0/24")]);
        let original = materialize(&config, &input, 1000, 1.0).unwrap();
        let bytes = serde_json::to_vec(&original).unwrap();
        let mut restored: MaterializedRow = serde_json::from_slice(&bytes).unwrap();
        restored.columns.remove("as_path"); // Re-extraction cannot produce edges now.
        let mut new_config = config.clone();
        new_config.derived_value_sources.push((
            "prefix_values".into(),
            DerivedValueSource::Column("prefix".into()),
        ));
        let samples = expand_cached(
            &new_config,
            &restored.columns,
            restored.timestamp_ms,
            restored.event_value,
            &restored.computed,
        )
        .unwrap();
        let edge_samples: Vec<_> = samples
            .iter()
            .filter(|s| s.labels.starts_with("prefix_values{") && !s.labels.contains("edge=\"\""))
            .collect();
        assert_eq!(edge_samples.len(), 2);
        assert!(edge_samples.iter().any(|s| s.labels.contains("('1','2')")));
        assert!(edge_samples.iter().any(|s| s.labels.contains("('2','3')")));
        assert!(edge_samples.iter().all(|s| s.labels.contains("8.8.8.0/24")));
    }

    #[test]
    fn transient_derivation_expands_with_persistence_disabled() {
        let rule = ComputedLabelConfig {
            r#type: "token_select".into(),
            source_col: "as_path".into(),
            tokenizer: Some("whitespace".into()),
            select: Some("last".into()),
            on_missing: Some("skip_sample".into()),
            ..Default::default()
        };
        let config = RowExpansionConfig {
            metric_name: "bgp".into(),
            label_sources: vec![LabelSource::Computed {
                name: "origin_as".into(),
                source_col: "as_path".into(),
                rule,
            }],
            derived_value_sources: vec![],
        };
        let input = row(&[("as_path", "64512 64513 64514")]);
        let samples = persist_and_expand(&config, &input, 1000, 1.0, None).unwrap();
        assert_eq!(samples.len(), 1);
        assert!(samples[0].labels.contains("origin_as=\"64514\""));
    }

    fn row(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn computed_rule(r#type: &str, source_col: &str) -> ComputedLabelConfig {
        ComputedLabelConfig {
            r#type: r#type.to_string(),
            source_col: source_col.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn plain_label_passthrough() {
        let config = RowExpansionConfig {
            metric_name: "requests".to_string(),
            label_sources: vec![LabelSource::Physical {
                name: "method".to_string(),
            }],
            derived_value_sources: vec![],
        };
        let row = row(&[("method", "GET")]);
        let samples = expand_row_to_samples(&config, &row, 1000, 1.0).unwrap();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].labels, "requests{method=\"GET\"}");
        assert_eq!(samples[0].value, 1.0);
        assert_eq!(samples[0].timestamp_ms, 1000);
    }

    #[test]
    fn computed_label_fans_out_multiple_samples() {
        let config = RowExpansionConfig {
            metric_name: "hops".to_string(),
            label_sources: vec![LabelSource::Computed {
                name: "hop_asn".to_string(),
                source_col: "as_path".to_string(),
                rule: computed_rule("token_explode", "as_path"),
            }],
            derived_value_sources: vec![],
        };
        let row = row(&[("as_path", "100 200 300")]);
        let samples = expand_row_to_samples(&config, &row, 5000, 1.0).unwrap();
        // 3 real-value variants (one per token) plus 1 representative
        // variant (hop_asn="") - the one a plain/non-fanout-grouped
        // aggregation on this same table matches, so it counts this row
        // once rather than 3 times. See sample_matches_fanout_labels in
        // ingest_source.rs.
        assert_eq!(samples.len(), 4);
        let labels: Vec<&str> = samples.iter().map(|s| s.labels.as_str()).collect();
        assert!(labels.contains(&"hops{hop_asn=\"\"}"));
        assert!(labels.contains(&"hops{hop_asn=\"100\"}"));
        assert!(labels.contains(&"hops{hop_asn=\"200\"}"));
        assert!(labels.contains(&"hops{hop_asn=\"300\"}"));
    }

    #[test]
    fn independent_fanout_labels_are_not_cross_joined() {
        // Two unrelated fan-out labels registered on the same table (e.g.
        // an edge-extraction query's as_edge and a full-path-listing
        // query's asn, both derived from as_path) must NOT be cartesian-
        // joined: a 3-hop path has 2 edges and 3 tokens, so this should
        // produce 1 (representative) + 2 (edge variants) + 3 (token
        // variants) = 6 samples, never 2*3=6-plus-cross-terms or worse.
        let config = RowExpansionConfig {
            metric_name: "bgp".to_string(),
            label_sources: vec![
                LabelSource::Computed {
                    name: "as_edge".to_string(),
                    source_col: "as_path".to_string(),
                    rule: computed_rule("token_pair_explode", "as_path"),
                },
                LabelSource::Computed {
                    name: "asn".to_string(),
                    source_col: "as_path".to_string(),
                    rule: computed_rule("token_explode", "as_path"),
                },
            ],
            derived_value_sources: vec![],
        };
        let row = row(&[("as_path", "100 200 300")]);
        let samples = expand_row_to_samples(&config, &row, 5000, 1.0).unwrap();
        assert_eq!(samples.len(), 1 + 2 + 3);

        let labels: Vec<&str> = samples.iter().map(|s| s.labels.as_str()).collect();
        // representative: both fan-out labels empty
        assert!(labels.contains(&"bgp{as_edge=\"\",asn=\"\"}"));
        // as_edge variants: asn stays empty, never a real asn value
        assert!(labels.contains(&"bgp{as_edge=\"('100','200')\",asn=\"\"}"));
        assert!(labels.contains(&"bgp{as_edge=\"('200','300')\",asn=\"\"}"));
        // asn variants: as_edge stays empty
        assert!(labels.contains(&"bgp{as_edge=\"\",asn=\"100\"}"));
        assert!(labels.contains(&"bgp{as_edge=\"\",asn=\"200\"}"));
        assert!(labels.contains(&"bgp{as_edge=\"\",asn=\"300\"}"));
    }

    #[test]
    fn empty_fanout_value_does_not_duplicate_representative_sample() {
        let config = RowExpansionConfig {
            metric_name: "bgp".to_string(),
            label_sources: vec![
                LabelSource::Computed {
                    name: "as_edge".to_string(),
                    source_col: "as_path".to_string(),
                    rule: computed_rule("token_pair_explode", "as_path"),
                },
                LabelSource::Computed {
                    name: "as_token".to_string(),
                    source_col: "as_path".to_string(),
                    rule: computed_rule("token_explode", "as_path"),
                },
            ],
            derived_value_sources: vec![],
        };
        let withdrawal = row(&[("as_path", "")]);
        let samples = expand_row_to_samples(&config, &withdrawal, 5000, 1.0).unwrap();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].labels, "bgp{as_edge=\"\",as_token=\"\"}");
    }

    #[test]
    fn derived_value_reemitted_under_its_own_metric() {
        let config = RowExpansionConfig {
            metric_name: "updates".to_string(),
            label_sources: vec![LabelSource::Physical {
                name: "peer".to_string(),
            }],
            derived_value_sources: vec![(
                "updates_med_avg".to_string(),
                DerivedValueSource::Column("med".to_string()),
            )],
        };
        let row = row(&[("peer", "1.1.1.1"), ("med", "42")]);
        let samples = expand_row_to_samples(&config, &row, 2000, 1.0).unwrap();
        assert_eq!(samples.len(), 2);
        assert_eq!(samples[0].labels, "updates_med_avg{peer=\"1.1.1.1\"}");
        assert_eq!(samples[0].value, 42.0);
        assert_eq!(samples[1].labels, "updates{peer=\"1.1.1.1\"}");
        assert_eq!(samples[1].value, 1.0);
    }

    #[test]
    fn non_numeric_computed_derived_value_uses_stable_distinct_surrogate() {
        let rule = ComputedLabelConfig {
            r#type: "token_select".into(),
            source_col: "as_path".into(),
            tokenizer: Some("char: ".into()),
            select: Some("last".into()),
            on_missing: Some("skip_sample".into()),
            ..Default::default()
        };
        let config = RowExpansionConfig {
            metric_name: "bgp".into(),
            label_sources: vec![],
            derived_value_sources: vec![(
                "origin_value".into(),
                DerivedValueSource::ComputedLabel {
                    source_col: "as_path".into(),
                    rule,
                },
            )],
        };
        let input = row(&[("as_path", "64500 {64501,64502}")]);
        let samples = expand_row_to_samples(&config, &input, 0, 1.0).unwrap();
        assert_eq!(samples.len(), 2);
        assert_eq!(samples[0].labels, "origin_value");
        assert_eq!(
            samples[0].value,
            stable_string_hash_as_exact_f64("{64501,64502}")
        );
    }

    #[test]
    fn missing_computed_label_is_encoded_for_per_state_routing() {
        let config = RowExpansionConfig {
            metric_name: "x".to_string(),
            label_sources: vec![LabelSource::Computed {
                name: "last_hop".to_string(),
                source_col: "as_path".to_string(),
                rule: ComputedLabelConfig {
                    on_missing: Some("skip_sample".to_string()),
                    ..computed_rule("token_select", "as_path")
                },
            }],
            derived_value_sources: vec![],
        };
        let row = row(&[("as_path", "")]);
        let samples = expand_row_to_samples(&config, &row, 0, 1.0).unwrap();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].labels, "x{last_hop=\"\"}");
    }

    #[test]
    fn arg_column_carries_timestamp_as_value_and_raw_string_as_arg() {
        let config = RowExpansionConfig {
            metric_name: "path".to_string(),
            label_sources: vec![LabelSource::Physical {
                name: "prefix".to_string(),
            }],
            derived_value_sources: vec![(
                "path_arg".to_string(),
                DerivedValueSource::ArgColumn {
                    source_col: "as_path".to_string(),
                },
            )],
        };
        let row = row(&[("prefix", "10.0.0.0/8"), ("as_path", "100 200")]);
        let samples = expand_row_to_samples(&config, &row, 9000, 1.0).unwrap();
        assert_eq!(samples[0].value, 9000.0);
        assert_eq!(samples[0].arg_value.as_deref(), Some("100 200"));
    }
}
