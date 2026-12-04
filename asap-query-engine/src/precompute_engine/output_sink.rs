use crate::data_model::{AggregateCore, PrecomputedOutput};
use crate::stores::durable_journal::DurableJournal;
use crate::stores::Store;
use std::sync::{Arc, Mutex};
use tracing::debug_span;

/// Trait for emitting completed window outputs.
pub trait OutputSink: Send + Sync {
    fn emit_batch(
        &self,
        outputs: Vec<(PrecomputedOutput, Box<dyn AggregateCore>)>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

/// Output sink that writes directly to a `Store`.
pub struct StoreOutputSink {
    store: Arc<dyn Store>,
}

impl StoreOutputSink {
    pub fn new(store: Arc<dyn Store>) -> Self {
        Self { store }
    }
}

impl OutputSink for StoreOutputSink {
    fn emit_batch(
        &self,
        outputs: Vec<(PrecomputedOutput, Box<dyn AggregateCore>)>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if outputs.is_empty() {
            return Ok(());
        }
        let _span = debug_span!("store_insert", batch_size = outputs.len()).entered();
        self.store.insert_precomputed_output_batch(outputs)
    }
}

/// Store sink that writes the same output to the in-memory query store and an
/// append-only durable journal. Recovery/replay can consume the journal before
/// serving queries; the journal is representation-polymorphic.
pub struct DurableStoreOutputSink {
    store: Arc<dyn Store>,
    journal: DurableJournal,
}

impl DurableStoreOutputSink {
    pub fn new(store: Arc<dyn Store>, dir: impl AsRef<std::path::Path>) -> std::io::Result<Self> {
        Ok(Self {
            store,
            journal: DurableJournal::open(dir)?,
        })
    }
}

impl OutputSink for DurableStoreOutputSink {
    fn emit_batch(
        &self,
        outputs: Vec<(PrecomputedOutput, Box<dyn AggregateCore>)>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        for (output, aggregate) in &outputs {
            self.journal.append(output, aggregate.as_ref())?;
        }
        self.store.insert_precomputed_output_batch(outputs)
    }
}

/// Output sink for raw passthrough mode — forwards raw samples to the store
/// without sketch computation. In this mode the samples are stored as
/// SumAccumulators (one per sample).
pub struct RawPassthroughSink {
    store: Arc<dyn Store>,
}

impl RawPassthroughSink {
    pub fn new(store: Arc<dyn Store>) -> Self {
        Self { store }
    }
}

impl OutputSink for RawPassthroughSink {
    fn emit_batch(
        &self,
        outputs: Vec<(PrecomputedOutput, Box<dyn AggregateCore>)>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if outputs.is_empty() {
            return Ok(());
        }
        let _span = debug_span!("store_insert_raw", batch_size = outputs.len()).entered();
        self.store.insert_precomputed_output_batch(outputs)
    }
}

/// A capturing sink for testing that stores all emitted outputs.
pub struct CapturingOutputSink {
    pub captured: Mutex<Vec<(PrecomputedOutput, Box<dyn AggregateCore>)>>,
}

impl CapturingOutputSink {
    pub fn new() -> Self {
        Self {
            captured: Mutex::new(Vec::new()),
        }
    }

    pub fn drain(&self) -> Vec<(PrecomputedOutput, Box<dyn AggregateCore>)> {
        self.captured.lock().unwrap().drain(..).collect()
    }

    pub fn len(&self) -> usize {
        self.captured.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.captured.lock().unwrap().is_empty()
    }
}

impl Default for CapturingOutputSink {
    fn default() -> Self {
        Self::new()
    }
}

impl OutputSink for CapturingOutputSink {
    fn emit_batch(
        &self,
        outputs: Vec<(PrecomputedOutput, Box<dyn AggregateCore>)>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.captured.lock().unwrap().extend(outputs);
        Ok(())
    }
}

/// A no-op sink for testing that just counts emitted batches.
pub struct NoopOutputSink {
    pub emit_count: std::sync::atomic::AtomicU64,
}

impl NoopOutputSink {
    pub fn new() -> Self {
        Self {
            emit_count: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

impl Default for NoopOutputSink {
    fn default() -> Self {
        Self::new()
    }
}

impl OutputSink for NoopOutputSink {
    fn emit_batch(
        &self,
        outputs: Vec<(PrecomputedOutput, Box<dyn AggregateCore>)>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.emit_count
            .fetch_add(outputs.len() as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
}
