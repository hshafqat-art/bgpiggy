use crate::data_model::StreamingConfig;
use crate::precompute_engine::config::PrecomputeEngineConfig;
use crate::precompute_engine::ingest_source::{IngestContext, IngestSource};
use crate::precompute_engine::output_sink::OutputSink;
use crate::precompute_engine::series_router::{SeriesRouter, WorkerMessage};
use crate::precompute_engine::worker::{Worker, WorkerRuntimeConfig};
use arc_swap::ArcSwap;
use asap_types::aggregation_config::AggregationConfig;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, AtomicUsize};
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{info, warn};

/// Shared diagnostic counters readable from outside the engine.
pub struct PrecomputeWorkerDiagnostics {
    pub worker_group_counts: Vec<Arc<AtomicUsize>>,
    pub worker_watermarks: Vec<Arc<AtomicI64>>,
}

/// A cloneable handle for applying runtime config updates to a running engine.
///
/// Obtained via `PrecomputeEngine::handle()` before calling `run()`.
/// Calling `update_streaming_config` swaps the ingest handler's agg_configs
/// atomically (lock-free via ArcSwap) and broadcasts the new map to all workers.
pub struct PrecomputeEngineHandle {
    router: SeriesRouter,
    ingest_agg_configs: Arc<ArcSwap<Vec<Arc<AggregationConfig>>>>,
    fanout_label_names: Arc<ArcSwap<HashSet<String>>>,
    computed_label_names: Arc<ArcSwap<HashSet<String>>>,
}

impl PrecomputeEngineHandle {
    pub async fn backfill_from_derived_events(
        &self,
        path: String,
        config: &StreamingConfig,
        target_aggregation_ids: HashSet<u64>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if target_aggregation_ids.is_empty() {
            return Ok(());
        }
        let fanout_label_names: HashSet<String> = config
            .computed_label_cols
            .iter()
            .filter(|(_, rule)| {
                matches!(rule.r#type.as_str(), "token_explode" | "token_pair_explode")
            })
            .map(|(name, _)| name.clone())
            .collect();
        let ctx = IngestContext {
            router: self.router.clone(),
            agg_configs: self.ingest_agg_configs.clone(),
            pass_raw_samples: false,
            fanout_label_names: Arc::new(ArcSwap::from_pointee(fanout_label_names)),
            computed_label_names: Arc::new(ArcSwap::from_pointee(
                config.computed_label_cols.keys().cloned().collect(),
            )),
            index_cache: Arc::new(std::sync::Mutex::new(None)),
        };
        Box::new(
            crate::precompute_engine::derived_replay::DerivedReplaySource {
                path,
                computed: config.computed_label_cols.clone(),
                derived: config.derived_value_cols.clone(),
                target_aggregation_ids: Some(target_aggregation_ids),
                shutdown_when_done: false,
            },
        )
        .run(ctx)
        .await
    }

    /// Apply a new streaming config to the running engine.
    ///
    /// Updates the ingest handler's agg_configs via a lock-free ArcSwap store,
    /// then broadcasts the new config map to all workers via their message channels.
    pub async fn update_streaming_config(
        &self,
        config: &StreamingConfig,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let agg_configs_map: HashMap<u64, Arc<AggregationConfig>> = config
            .get_all_aggregation_configs()
            .iter()
            .map(|(&id, cfg)| (id, Arc::new(cfg.clone())))
            .collect();
        let agg_configs_vec: Vec<Arc<AggregationConfig>> =
            agg_configs_map.values().cloned().collect();

        self.ingest_agg_configs.store(Arc::new(agg_configs_vec));
        let fanout_label_names: HashSet<String> = config
            .computed_label_cols
            .iter()
            .filter(|(_, rule)| {
                matches!(rule.r#type.as_str(), "token_explode" | "token_pair_explode")
            })
            .map(|(name, _)| name.clone())
            .collect();
        self.fanout_label_names.store(Arc::new(fanout_label_names));
        self.computed_label_names.store(Arc::new(
            config.computed_label_cols.keys().cloned().collect(),
        ));
        self.router
            .broadcast_update_agg_configs(agg_configs_map)
            .await?;

        info!(
            "PrecomputeEngineHandle: applied new streaming config ({} aggregations)",
            config.get_all_aggregation_configs().len()
        );
        Ok(())
    }
}

/// The top-level precompute engine orchestrator.
///
/// Creates worker threads and drives all registered ingest sources.
/// Call `handle()` before `run()` to obtain a `PrecomputeEngineHandle` for
/// applying runtime config updates while the engine is running.
pub struct PrecomputeEngine {
    config: PrecomputeEngineConfig,
    streaming_config: Arc<StreamingConfig>,
    output_sink: Arc<dyn OutputSink>,
    diagnostics: Arc<PrecomputeWorkerDiagnostics>,
    sources: Vec<Box<dyn IngestSource>>,
    /// Channels created at construction so handle() can be extracted before run().
    senders: Vec<mpsc::Sender<WorkerMessage>>,
    receivers: Option<Vec<mpsc::Receiver<WorkerMessage>>>,
    /// Shared ingest agg_configs, swappable at runtime.
    ingest_agg_configs: Arc<ArcSwap<Vec<Arc<AggregationConfig>>>>,
    /// Shared set of fanout labels, swappable with runtime config updates.
    fanout_label_names: Arc<ArcSwap<HashSet<String>>>,
    computed_label_names: Arc<ArcSwap<HashSet<String>>>,
}

impl PrecomputeEngine {
    pub fn new(
        config: PrecomputeEngineConfig,
        streaming_config: Arc<StreamingConfig>,
        output_sink: Arc<dyn OutputSink>,
        sources: Vec<Box<dyn IngestSource>>,
    ) -> Self {
        let worker_group_counts = (0..config.num_workers)
            .map(|_| Arc::new(AtomicUsize::new(0)))
            .collect();
        let worker_watermarks = (0..config.num_workers)
            .map(|_| Arc::new(AtomicI64::new(i64::MIN)))
            .collect();
        let diagnostics = Arc::new(PrecomputeWorkerDiagnostics {
            worker_group_counts,
            worker_watermarks,
        });

        let channel_size = config.channel_buffer_size;
        let mut senders = Vec::with_capacity(config.num_workers);
        let mut receivers = Vec::with_capacity(config.num_workers);
        for _ in 0..config.num_workers {
            let (tx, rx) = mpsc::channel::<WorkerMessage>(channel_size);
            senders.push(tx);
            receivers.push(rx);
        }

        let agg_configs_vec: Vec<Arc<AggregationConfig>> = streaming_config
            .get_all_aggregation_configs()
            .values()
            .map(|cfg| Arc::new(cfg.clone()))
            .collect();
        let ingest_agg_configs = Arc::new(ArcSwap::from_pointee(agg_configs_vec));
        let fanout_label_names: HashSet<String> = streaming_config
            .computed_label_cols
            .iter()
            .filter(|(_, rule)| {
                matches!(rule.r#type.as_str(), "token_explode" | "token_pair_explode")
            })
            .map(|(name, _)| name.clone())
            .collect();
        let fanout_label_names = Arc::new(ArcSwap::from_pointee(fanout_label_names));
        let computed_label_names = Arc::new(ArcSwap::from_pointee(
            streaming_config
                .computed_label_cols
                .keys()
                .cloned()
                .collect(),
        ));

        Self {
            config,
            streaming_config,
            output_sink,
            diagnostics,
            sources,
            senders,
            receivers: Some(receivers),
            ingest_agg_configs,
            fanout_label_names,
            computed_label_names,
        }
    }

    /// Get a handle to worker diagnostics, readable even after `run()` starts.
    pub fn diagnostics(&self) -> Arc<PrecomputeWorkerDiagnostics> {
        self.diagnostics.clone()
    }

    /// Return a handle for applying runtime config updates to this engine.
    /// Must be called before `run()`.
    pub fn handle(&self) -> PrecomputeEngineHandle {
        PrecomputeEngineHandle {
            router: SeriesRouter::new(self.senders.clone()),
            ingest_agg_configs: self.ingest_agg_configs.clone(),
            fanout_label_names: self.fanout_label_names.clone(),
            computed_label_names: self.computed_label_names.clone(),
        }
    }

    /// Start the precompute engine. This spawns worker tasks and all registered
    /// ingest sources, then blocks until shutdown.
    pub async fn run(mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let num_workers = self.config.num_workers;

        let receivers = self
            .receivers
            .take()
            .expect("PrecomputeEngine::run() called twice");

        // Build the router from the pre-created senders.
        let router = SeriesRouter::new(self.senders.clone());

        // Build aggregation config map from streaming config for workers.
        let agg_configs: HashMap<u64, Arc<AggregationConfig>> = self
            .streaming_config
            .get_all_aggregation_configs()
            .iter()
            .map(|(&id, cfg)| (id, Arc::new(cfg.clone())))
            .collect();

        // Spawn workers
        let mut worker_handles = Vec::with_capacity(num_workers);
        for (id, rx) in receivers.into_iter().enumerate() {
            let worker = Worker::new(
                id,
                rx,
                self.output_sink.clone(),
                agg_configs.clone(),
                WorkerRuntimeConfig {
                    max_buffer_per_series: self.config.max_buffer_per_series,
                    allowed_lateness_ms: self.config.allowed_lateness_ms,
                    pass_raw_samples: self.config.pass_raw_samples,
                    raw_mode_aggregation_id: self.config.raw_mode_aggregation_id,
                    late_data_policy: self.config.late_data_policy,
                    wall_clock_grace_period_ms: self.config.wall_clock_grace_period_ms,
                },
                self.diagnostics.worker_group_counts[id].clone(),
                self.diagnostics.worker_watermarks[id].clone(),
                self.diagnostics.worker_watermarks.to_vec(),
            );
            let handle = tokio::spawn(async move {
                worker.run().await;
            });
            worker_handles.push(handle);
        }

        info!("PrecomputeEngine started with {} workers", num_workers);

        // Build the ingest context shared by all sources.
        // The ArcSwap pointer is the same one held by PrecomputeEngineHandle, so
        // handle.update_streaming_config() is immediately visible to every source.
        let ctx = IngestContext {
            router: router.clone(),
            agg_configs: self.ingest_agg_configs.clone(),
            pass_raw_samples: self.config.pass_raw_samples,
            fanout_label_names: self.fanout_label_names.clone(),
            computed_label_names: self.computed_label_names.clone(),
            index_cache: Arc::new(std::sync::Mutex::new(None)),
        };

        // Flush timer: periodically signal workers to close idle windows.
        let flush_router = router.clone();
        let flush_interval_ms = self.config.flush_interval_ms;
        tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(tokio::time::Duration::from_millis(flush_interval_ms));
            loop {
                interval.tick().await;
                if let Err(e) = flush_router.broadcast_flush().await {
                    warn!("Flush broadcast error: {}", e);
                    break;
                }
            }
        });

        // Spawn each ingest source.
        let mut source_handles = Vec::with_capacity(self.sources.len());
        for source in self.sources {
            let ctx = ctx.clone();
            let handle = tokio::spawn(async move {
                if let Err(e) = source.run(ctx).await {
                    warn!("Ingest source error: {}", e);
                }
            });
            source_handles.push(handle);
        }

        // Block until all sources finish (normally only on shutdown).
        for handle in source_handles {
            let _ = handle.await;
        }

        for handle in worker_handles {
            let _ = handle.await;
        }

        Ok(())
    }
}
