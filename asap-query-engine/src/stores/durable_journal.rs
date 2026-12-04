//! Append-only durable records for precomputed state.
//!
//! The journal deliberately stores the window metadata and serialized
//! accumulator payload, rather than only a sketch-specific format. This keeps
//! durability independent of the current representation policy and allows
//! exact/intermediate records to be added later.

use crate::data_model::{AggregateCore, AggregationType, PrecomputedOutput, StreamingConfig};
use crate::stores::Store;
use std::fs::{create_dir_all, OpenOptions};
use std::io::{BufRead, BufReader};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub struct DurableJournal {
    path: PathBuf,
    writer: Mutex<BufWriter<std::fs::File>>,
}

impl DurableJournal {
    pub fn open(dir: impl AsRef<Path>) -> std::io::Result<Self> {
        create_dir_all(dir.as_ref())?;
        let path = dir.as_ref().join("precomputed-state.jsonl");
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self {
            path,
            writer: Mutex::new(BufWriter::new(file)),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Append one self-describing record and flush it before returning. The
    /// accumulator bytes are retained alongside metadata, so this is not a
    /// sketch-only persistence mechanism.
    pub fn append(
        &self,
        output: &PrecomputedOutput,
        aggregate: &dyn AggregateCore,
    ) -> std::io::Result<()> {
        let record = serde_json::json!({
            "start_timestamp": output.start_timestamp,
            "end_timestamp": output.end_timestamp,
            "aggregation_id": output.aggregation_id,
            "key": output.key,
            "aggregation_type": format!("{}", aggregate.get_accumulator_type()),
            "payload_hex": hex::encode(aggregate.serialize_to_bytes()),
        });
        let mut writer = self.writer.lock().expect("journal lock poisoned");
        serde_json::to_writer(&mut *writer, &record).map_err(std::io::Error::other)?;
        writer.write_all(b"\n")?;
        writer.flush()
    }

    /// Read durable records for startup recovery. Payload decoding remains in
    /// `PrecomputedOutput`, keeping the journal format independent of the
    /// concrete accumulator implementation.
    pub fn read_records(&self) -> std::io::Result<Vec<serde_json::Value>> {
        let file = std::fs::File::open(&self.path)?;
        BufReader::new(file)
            .lines()
            .map(|line| {
                let line = line?;
                serde_json::from_str(&line).map_err(std::io::Error::other)
            })
            .collect()
    }

    /// Replay all durable windows into a serving store before it accepts
    /// queries. Records whose aggregation ID is no longer present in the
    /// current streaming configuration are skipped: this permits config
    /// evolution without preventing startup.
    pub fn replay_into(
        &self,
        store: &dyn Store,
        config: &StreamingConfig,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
        let records = self.read_records()?;
        let mut recovered = 0;
        for record in records {
            let id = record
                .get("aggregation_id")
                .and_then(|v| v.as_u64())
                .ok_or("journal record missing aggregation_id")?;
            let Some(aggregation_config) = config.get_aggregation_config(id) else {
                continue;
            };
            let output: PrecomputedOutput = serde_json::from_value(serde_json::json!({
                "start_timestamp": record["start_timestamp"],
                "end_timestamp": record["end_timestamp"],
                "aggregation_id": id,
                "key": record.get("key").cloned().unwrap_or(serde_json::Value::Null),
            }))?;
            let ty: AggregationType = record["aggregation_type"]
                .as_str()
                .ok_or("journal record missing aggregation_type")?
                .parse()?;
            let payload = hex::decode(
                record["payload_hex"]
                    .as_str()
                    .ok_or("journal record missing payload_hex")?,
            )?;
            let aggregate = PrecomputedOutput::create_precompute_from_bytes_with_sub_type(
                ty,
                &aggregation_config.aggregation_sub_type,
                &payload,
            )?;
            store.insert_precomputed_output(output, aggregate)?;
            recovered += 1;
        }
        Ok(recovered)
    }
}
