use crate::data_model::KeyByLabelValues;
use asap_types::aggregation_config::AggregationConfig;
use futures::future::try_join_all;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};
use xxhash_rust::xxh64::xxh64;

/// A message sent from the router to a worker.
#[derive(Debug)]
pub enum WorkerMessage {
    /// A batch of samples for the same series, routed by series key.
    /// Used in `pass_raw_samples` mode where no aggregation is needed.
    RawSamples {
        series_key: String,
        samples: Vec<(i64, f64)>, // (timestamp_ms, value)
        ingest_received_at: Instant,
    },
    /// A batch of samples destined for a specific aggregation group.
    /// All samples share the same (agg_id, group_key) and are fed into
    /// a single shared accumulator (like Arroyo's GROUP BY).
    GroupSamples {
        agg_id: u64,
        /// Grouping label values joined by semicolons (e.g. "constant").
        /// Empty string if the aggregation has no grouping labels.
        group_key: String,
        /// Each entry contains the aggregated-label key and resolved scalar.
        /// The router already parsed the source labels to evaluate filters;
        /// preparing these fields there avoids reparsing the full rendered
        /// BGP series string once per matching maintained state in workers.
        samples: Vec<(KeyByLabelValues, i64, f64, Option<String>)>,
        ingest_received_at: Instant,
    },
    /// First phase of an acknowledged flush. Every worker publishes its
    /// local watermark before any worker consumes peer watermarks.
    PublishWatermark {
        /// Optional source-boundary watermark. Batch sources know that a file
        /// covers a complete interval even when its final record is earlier
        /// than the interval boundary.
        watermark_ms: Option<i64>,
        ack: oneshot::Sender<()>,
    },
    /// Signal the worker to flush/check idle windows.  When `ack` is present,
    /// the worker must reply only after every earlier message in its FIFO has
    /// been processed and the flush output has reached the store.
    Flush {
        ack: Option<oneshot::Sender<Result<(), String>>>,
    },
    /// Graceful shutdown.
    Shutdown,
    /// Push a new set of aggregation configs to this worker.
    /// Workers replace their local map on receipt; new agg_ids are picked up
    /// lazily the next time a matching sample arrives.
    UpdateAggConfigs(HashMap<u64, Arc<AggregationConfig>>),
}

/// Routes incoming samples to one of N workers based on a consistent hash.
#[derive(Clone)]
pub struct SeriesRouter {
    senders: Vec<mpsc::Sender<WorkerMessage>>,
    num_workers: usize,
}

impl SeriesRouter {
    pub fn new(senders: Vec<mpsc::Sender<WorkerMessage>>) -> Self {
        let num_workers = senders.len();
        Self {
            senders,
            num_workers,
        }
    }

    /// Route a pre-grouped batch of group messages to workers concurrently.
    ///
    /// Each `GroupSamples` message is routed by `hash(agg_id, group_key)`.
    /// Messages within a single worker are sent sequentially to preserve ordering.
    pub async fn route_group_batch(
        &self,
        messages: Vec<WorkerMessage>,
        _ingest_received_at: Instant,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Group messages by target worker index
        let mut per_worker: HashMap<usize, Vec<WorkerMessage>> = HashMap::new();
        for msg in messages {
            let worker_idx = match &msg {
                WorkerMessage::GroupSamples {
                    agg_id, group_key, ..
                } => self.worker_for_group(*agg_id, group_key),
                WorkerMessage::RawSamples { series_key, .. } => self.worker_for(series_key),
                _ => 0,
            };
            per_worker.entry(worker_idx).or_default().push(msg);
        }

        // Send to each worker concurrently
        try_join_all(per_worker.into_iter().map(|(worker_idx, messages)| {
            let sender = &self.senders[worker_idx];
            async move {
                for msg in messages {
                    sender
                        .send(msg)
                        .await
                        .map_err(|e| format!("Failed to send to worker {}: {}", worker_idx, e))?;
                }
                Ok::<(), String>(())
            }
        }))
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
            Box::new(std::io::Error::other(e))
        })?;

        Ok(())
    }

    /// Flush every worker and wait until all preceding routed samples are
    /// queryable.  Merely enqueueing a flush is not a visibility barrier: a
    /// replay driver can otherwise issue a query while worker mailboxes still
    /// contain samples from the file it just declared complete.
    pub async fn broadcast_flush(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.broadcast_flush_with_watermark(None).await
    }

    /// Flush all workers through a source-declared event-time boundary.
    /// This is used by fixed-interval batch inputs such as five-minute MRT
    /// files, where query-ready means the entire file interval is visible.
    pub async fn broadcast_flush_through(
        &self,
        watermark_ms: i64,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.broadcast_flush_with_watermark(Some(watermark_ms))
            .await
    }

    async fn broadcast_flush_with_watermark(
        &self,
        watermark_ms: Option<i64>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut watermark_acks = Vec::with_capacity(self.senders.len());
        for (i, sender) in self.senders.iter().enumerate() {
            let (ack_tx, ack_rx) = oneshot::channel();
            sender
                .send(WorkerMessage::PublishWatermark {
                    watermark_ms,
                    ack: ack_tx,
                })
                .await
                .map_err(|e| format!("Failed to request watermark from worker {}: {}", i, e))?;
            watermark_acks.push((i, ack_rx));
        }
        for (i, acknowledgement) in watermark_acks {
            acknowledgement
                .await
                .map_err(|_| format!("Worker {} dropped its watermark acknowledgement", i))?;
        }

        let mut acknowledgements = Vec::with_capacity(self.senders.len());
        for (i, sender) in self.senders.iter().enumerate() {
            let (ack_tx, ack_rx) = oneshot::channel();
            sender
                .send(WorkerMessage::Flush { ack: Some(ack_tx) })
                .await
                .map_err(|e| format!("Failed to send flush to worker {}: {}", i, e))?;
            acknowledgements.push((i, ack_rx));
        }
        for (i, acknowledgement) in acknowledgements {
            acknowledgement
                .await
                .map_err(|_| format!("Worker {} dropped its flush acknowledgement", i))?
                .map_err(|e| format!("Worker {} flush failed: {}", i, e))?;
        }
        Ok(())
    }

    /// Broadcast updated aggregation configs to all workers.
    pub async fn broadcast_update_agg_configs(
        &self,
        agg_configs: HashMap<u64, Arc<AggregationConfig>>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        for (i, sender) in self.senders.iter().enumerate() {
            sender
                .send(WorkerMessage::UpdateAggConfigs(agg_configs.clone()))
                .await
                .map_err(|e| format!("Failed to send UpdateAggConfigs to worker {}: {}", i, e))?;
        }
        Ok(())
    }

    /// Broadcast shutdown to all workers.
    pub async fn broadcast_shutdown(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        for (i, sender) in self.senders.iter().enumerate() {
            sender
                .send(WorkerMessage::Shutdown)
                .await
                .map_err(|e| format!("Failed to send shutdown to worker {}: {}", i, e))?;
        }
        Ok(())
    }

    /// Determine which worker handles a given group key.
    fn worker_for_group(&self, agg_id: u64, group_key: &str) -> usize {
        // Hash both agg_id and group_key together for consistent routing
        let mut hash_input = agg_id.to_le_bytes().to_vec();
        hash_input.extend_from_slice(group_key.as_bytes());
        let hash = xxh64(&hash_input, 0);
        (hash as usize) % self.num_workers
    }

    /// Determine which worker handles a given series key (for raw mode).
    fn worker_for(&self, series_key: &str) -> usize {
        let hash = xxh64(series_key.as_bytes(), 0);
        (hash as usize) % self.num_workers
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_consistent_group_routing() {
        let (senders, _receivers): (Vec<_>, Vec<_>) =
            (0..4).map(|_| mpsc::channel::<WorkerMessage>(10)).unzip();

        let router = SeriesRouter::new(senders);

        // Same (agg_id, group_key) should always go to the same worker
        let w1 = router.worker_for_group(1, "constant");
        let w2 = router.worker_for_group(1, "constant");
        assert_eq!(w1, w2);

        // Different group keys may go to different workers
        let _ = router.worker_for_group(1, "sine");
        assert!(router.worker_for_group(1, "linear-up") < 4);

        // Different agg_ids with same group key may go to different workers
        let _ = router.worker_for_group(2, "constant");
        assert!(router.worker_for_group(2, "constant") < 4);
    }

    #[test]
    fn test_raw_mode_routing() {
        let (senders, _receivers): (Vec<_>, Vec<_>) =
            (0..4).map(|_| mpsc::channel::<WorkerMessage>(10)).unzip();

        let router = SeriesRouter::new(senders);

        // Same key should always go to the same worker
        let w1 = router.worker_for("cpu{host=\"a\"}");
        let w2 = router.worker_for("cpu{host=\"a\"}");
        assert_eq!(w1, w2);
        assert!(router.worker_for("mem{host=\"a\"}") < 4);
    }

    #[tokio::test]
    async fn broadcast_flush_waits_for_worker_visibility_ack() {
        let (sender, mut receiver) = mpsc::channel::<WorkerMessage>(4);
        let router = SeriesRouter::new(vec![sender]);

        router
            .route_group_batch(
                vec![WorkerMessage::RawSamples {
                    series_key: "series".into(),
                    samples: vec![(1, 1.0)],
                    ingest_received_at: Instant::now(),
                }],
                Instant::now(),
            )
            .await
            .unwrap();

        let worker = tokio::spawn(async move {
            assert!(matches!(
                receiver.recv().await,
                Some(WorkerMessage::RawSamples { .. })
            ));
            let Some(WorkerMessage::PublishWatermark {
                watermark_ms: None,
                ack: watermark_ack,
            }) = receiver.recv().await
            else {
                panic!("expected watermark publication after the sample");
            };
            watermark_ack.send(()).unwrap();
            let Some(WorkerMessage::Flush { ack: Some(ack) }) = receiver.recv().await else {
                panic!("expected acknowledged flush after the sample");
            };
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            ack.send(Ok(())).unwrap();
        });

        let flush = router.broadcast_flush();
        tokio::pin!(flush);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(5), &mut flush)
                .await
                .is_err(),
            "flush returned before the worker made prior samples visible"
        );
        flush.await.unwrap();
        worker.await.unwrap();
    }

    #[tokio::test]
    async fn broadcast_flush_through_publishes_source_boundary() {
        let (sender, mut receiver) = mpsc::channel::<WorkerMessage>(2);
        let router = SeriesRouter::new(vec![sender]);
        let worker = tokio::spawn(async move {
            let Some(WorkerMessage::PublishWatermark {
                watermark_ms: Some(300_000),
                ack,
            }) = receiver.recv().await
            else {
                panic!("expected the complete MRT interval boundary");
            };
            ack.send(()).unwrap();
            let Some(WorkerMessage::Flush { ack: Some(ack) }) = receiver.recv().await else {
                panic!("expected acknowledged flush");
            };
            ack.send(Ok(())).unwrap();
        });
        router.broadcast_flush_through(300_000).await.unwrap();
        worker.await.unwrap();
    }
}
