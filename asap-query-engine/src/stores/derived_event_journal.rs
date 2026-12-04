//! Durable, reusable ingest-time derived observations.
//!
//! Unlike the precomputed-state journal, this log is keyed by the semantic
//! operator that produced an observation. Multiple summaries can replay or
//! subscribe to the same derived stream without re-expanding raw BGP rows.

use serde::{Deserialize, Serialize};
use std::fs::{create_dir_all, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct DerivedEventKey {
    pub operator: String,
    pub source_filter: String,
    pub schema: String,
    pub version: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DerivedEvent {
    pub key: DerivedEventKey,
    pub timestamp_ms: i64,
    pub fields: serde_json::Map<String, serde_json::Value>,
}

pub struct DerivedEventJournal {
    path: PathBuf,
    writer: Mutex<BufWriter<std::fs::File>>,
}

impl DerivedEventJournal {
    pub fn open(dir: impl AsRef<Path>) -> std::io::Result<Self> {
        create_dir_all(dir.as_ref())?;
        let path = dir.as_ref().join("derived-events.jsonl");
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self {
            path,
            writer: Mutex::new(BufWriter::new(file)),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn append(&self, event: &DerivedEvent) -> std::io::Result<()> {
        let mut writer = self.writer.lock().expect("derived journal lock poisoned");
        serde_json::to_writer(&mut *writer, event).map_err(std::io::Error::other)?;
        writer.write_all(b"\n")?;
        writer.flush()
    }

    pub fn flush_sync(&self) -> std::io::Result<()> {
        let mut writer = self.writer.lock().expect("derived journal lock poisoned");
        writer.flush()?;
        writer.get_ref().sync_data()
    }

    pub fn read_events(&self) -> std::io::Result<Vec<DerivedEvent>> {
        BufReader::new(std::fs::File::open(&self.path)?)
            .lines()
            .map(|line| serde_json::from_str(&line?).map_err(std::io::Error::other))
            .collect()
    }
}
