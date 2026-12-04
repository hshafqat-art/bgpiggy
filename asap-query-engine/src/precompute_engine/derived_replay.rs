use super::ingest_source::{
    route_decoded_samples, route_decoded_samples_to_aggregation_ids, IngestContext, IngestSource,
};
use crate::drivers::ingest::prometheus_remote_write::DecodedSample;
use crate::stores::derived_event_journal::DerivedEvent;
use asap_types::computed_label::ComputedLabelConfig;
use asap_types::derived_value::DerivedValueConfig;
use std::collections::HashSet;
use std::io::{BufRead, BufReader};
use std::time::Instant;

/// Replays observations into the current aggregation configuration. The caller
/// must use a fresh summary directory to avoid mixing checkpoints with replay.
pub struct DerivedReplaySource {
    pub path: String,
    pub computed:
        std::collections::HashMap<String, asap_types::computed_label::ComputedLabelConfig>,
    pub derived: Vec<asap_types::derived_value::DerivedValueConfig>,
    /// When set, materialized observations are routed only into these new
    /// aggregation IDs. This lets a later query build newly requested summaries
    /// from the derived-event journal without double-counting summaries that
    /// were already recovered from precomputed-state.jsonl.
    pub target_aggregation_ids: Option<HashSet<u64>>,
    /// Batch replay mode owns the engine lifetime and should shut workers down.
    /// Online backfill during dynamic plan updates must leave workers alive.
    pub shutdown_when_done: bool,
}

#[async_trait::async_trait]
impl IngestSource for DerivedReplaySource {
    async fn run(
        self: Box<Self>,
        ctx: IngestContext,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let reader = BufReader::new(std::fs::File::open(&self.path)?);
        let mut batch = Vec::new();
        for line in reader.lines() {
            let event: DerivedEvent = serde_json::from_str(&line?)?;
            let samples = replay_event_to_samples(&event, &self.computed, &self.derived)?;
            if event.key.schema == "materialized_row_v1" {
                route_replay_samples(&ctx, samples, self.target_aggregation_ids.as_ref()).await?;
                continue;
            }
            batch.extend(samples);
            if batch.len() == 1000 {
                route_replay_samples(
                    &ctx,
                    std::mem::take(&mut batch),
                    self.target_aggregation_ids.as_ref(),
                )
                .await?;
            }
        }
        if !batch.is_empty() {
            route_replay_samples(&ctx, batch, self.target_aggregation_ids.as_ref()).await?;
        }
        ctx.router.broadcast_flush().await?;
        if self.shutdown_when_done {
            ctx.router.broadcast_shutdown().await?;
        }
        Ok(())
    }
}

pub(crate) fn replay_event_to_samples(
    event: &DerivedEvent,
    computed: &std::collections::HashMap<String, ComputedLabelConfig>,
    derived: &[DerivedValueConfig],
) -> Result<Vec<DecodedSample>, Box<dyn std::error::Error + Send + Sync>> {
    if event.key.schema == "materialized_row_v1" && event.key.version == 1 {
        let row: super::row_expansion::MaterializedRow =
            serde_json::from_value(serde_json::Value::Object(event.fields.clone()))?;
        for rule in computed.values() {
            if !row
                .computed
                .contains_key(&super::row_expansion::operator_key(rule))
            {
                return Err("requested derivation is absent from materialization; backfill/re-ingest required".into());
            }
        }
        let mut config =
            super::mrt_ingest::build_row_expansion_config(&row.metric, computed, derived)?;
        config
            .label_sources
            .retain(|s| !matches!(s, super::row_expansion::LabelSource::Physical { .. }));
        let mut columns: Vec<_> = row.columns.keys().cloned().collect();
        columns.sort();
        config.label_sources.extend(
            columns
                .into_iter()
                .map(|name| super::row_expansion::LabelSource::Physical { name }),
        );
        return super::row_expansion::expand_cached(
            &config,
            &row.columns,
            row.timestamp_ms,
            row.event_value,
            &row.computed,
        )
        .map_err(|e| std::io::Error::other(e).into());
    }

    if event.key.version != 1 || event.key.schema != "decoded_sample_v1" {
        return Err("unsupported derived event schema/version".into());
    }
    Ok(vec![DecodedSample {
        labels: event
            .fields
            .get("labels")
            .and_then(|v| v.as_str())
            .ok_or("missing labels")?
            .into(),
        timestamp_ms: event.timestamp_ms,
        value: event
            .fields
            .get("value")
            .and_then(|v| v.as_f64())
            .ok_or("missing value")?,
        arg_value: event
            .fields
            .get("arg_value")
            .and_then(|v| v.as_str())
            .map(str::to_owned),
    }])
}

async fn route_replay_samples(
    ctx: &IngestContext,
    samples: Vec<DecodedSample>,
    target_aggregation_ids: Option<&HashSet<u64>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    match target_aggregation_ids {
        Some(ids) => {
            route_decoded_samples_to_aggregation_ids(ctx, samples, Instant::now(), ids).await
        }
        None => route_decoded_samples(ctx, samples, Instant::now()).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::precompute_engine::row_expansion::{materialize, LabelSource, RowExpansionConfig};
    use crate::stores::derived_event_journal::{DerivedEvent, DerivedEventKey};
    use serde_json::json;
    use std::collections::HashMap;

    fn origin_rule() -> ComputedLabelConfig {
        ComputedLabelConfig {
            r#type: "token_select".into(),
            source_col: "as_path".into(),
            tokenizer: Some("whitespace".into()),
            select: Some("last".into()),
            on_missing: Some("skip_sample".into()),
            ..Default::default()
        }
    }

    fn materialized_origin_event() -> DerivedEvent {
        let rule = origin_rule();
        let config = RowExpansionConfig {
            metric_name: "bgp_updates".into(),
            label_sources: vec![LabelSource::Computed {
                name: "origin_as".into(),
                source_col: "as_path".into(),
                rule,
            }],
            derived_value_sources: vec![],
        };
        let mut row = HashMap::new();
        row.insert("as_path".to_string(), "64512 64513 64514".to_string());
        row.insert("prefix".to_string(), "203.0.113.0/24".to_string());
        let materialized = materialize(&config, &row, 1_700_000_000_000, 1.0).unwrap();
        DerivedEvent {
            key: DerivedEventKey {
                operator: "bgp_updates".into(),
                source_filter: String::new(),
                schema: "materialized_row_v1".into(),
                version: 1,
            },
            timestamp_ms: materialized.timestamp_ms,
            fields: serde_json::to_value(materialized)
                .unwrap()
                .as_object()
                .unwrap()
                .clone(),
        }
    }

    #[test]
    fn persisted_stateless_derivation_replays_without_raw_recompute() {
        let event = materialized_origin_event();
        let mut computed = HashMap::new();
        computed.insert("origin_as".to_string(), origin_rule());
        let samples = replay_event_to_samples(&event, &computed, &[]).unwrap();
        assert!(samples
            .iter()
            .any(|s| s.labels.contains("origin_as=\"64514\"")));
    }

    #[test]
    fn missing_persisted_derivation_requires_backfill_or_reingest() {
        let event = materialized_origin_event();
        let mut computed = HashMap::new();
        computed.insert(
            "path_len".to_string(),
            ComputedLabelConfig {
                r#type: "split_length".into(),
                source_col: "as_path".into(),
                tokenizer: Some("whitespace".into()),
                ..Default::default()
            },
        );
        let err = replay_event_to_samples(&event, &computed, &[])
            .unwrap_err()
            .to_string();
        assert!(err.contains("backfill/re-ingest required"));
    }

    #[test]
    fn persisted_stateful_event_replays_emitted_event_not_internal_history() {
        let mut fields = serde_json::Map::new();
        fields.insert(
            "labels".into(),
            json!("derived_path_changes{prefix=\"203.0.113.0/24\"}"),
        );
        fields.insert("value".into(), json!(1.0));
        let event = DerivedEvent {
            key: DerivedEventKey {
                operator: "stateful_transition".into(),
                source_filter: String::new(),
                schema: "decoded_sample_v1".into(),
                version: 1,
            },
            timestamp_ms: 1_700_000_000_000,
            fields,
        };
        let samples = replay_event_to_samples(&event, &HashMap::new(), &[]).unwrap();
        assert_eq!(samples.len(), 1);
        assert_eq!(
            samples[0].labels,
            "derived_path_changes{prefix=\"203.0.113.0/24\"}"
        );
        assert_eq!(samples[0].value, 1.0);
    }
}
