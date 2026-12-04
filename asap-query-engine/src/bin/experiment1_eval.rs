//! Experiment 1 harness: full BGPQueryBench workload, served from a real
//! maintained store built by real historical MRT ingest, timed per query.
//!
//! Unlike dashboard_eval.rs (which instantiates one template at several
//! externally-chosen {T0}/{T1} ranges), every query here already carries
//! its own literal timestamp bounds - BGPQueryBench's real, grounded SQL.
//! Each query's own window is recovered directly from its SQL text via the
//! same `extract_ts_bound` the real recognizer/planner use, so nothing
//! about the query is invented or normalized before it reaches the planner.
//!
//! Pipeline, matching the real production path exactly:
//!   SQL -> real asap-planner (recognizer/planner) -> streaming_config.yaml
//!       -> real MrtBatchDirectoryIngestSource (historical BGP ingest)
//!       -> real PrecomputeEngine (maintained state)
//!       -> real SimpleEngine::handle_query (serve)
//!       -> result
//!
//! Usage:
//!   cargo run --release --bin experiment1_eval -- \
//!     --queries /tmp/smoke_queries.json \
//!     --mrt-dir /tmp/mrt_smoke_subset \
//!     --planner-bin target/release/asap-planner \
//!     --repo-root . \
//!     --out /tmp/experiment1_bgpsketch_results.json

use clap::Parser;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Instant;

use query_engine_rust::data_model::{LockStrategy, QueryLanguage};
use query_engine_rust::engines::{QueryResult, SimpleEngine};
use query_engine_rust::precompute_engine::config::{LateDataPolicy, PrecomputeEngineConfig};
use query_engine_rust::precompute_engine::output_sink::StoreOutputSink;
use query_engine_rust::precompute_engine::{
    IngestSource, MrtBatchDirectoryIngestConfig, MrtBatchDirectoryIngestSource,
};
use query_engine_rust::stores::SimpleMapStore;
use query_engine_rust::utils::file_io::{read_inference_config, read_streaming_config};
use sql_utilities::extract_ts_bound;

#[derive(Parser, Debug)]
#[command(about = "Experiment 1: full BGPQueryBench workload end-to-end, real ingest, real serve")]
struct Args {
    /// JSON file: [{id, family, question, sql}, ...] - BGPQueryBench queries verbatim.
    #[arg(long)]
    queries: PathBuf,

    /// Directory of real MRT files to ingest as one batch.
    #[arg(long)]
    mrt_dir: String,

    /// Max files ingested concurrently.
    #[arg(long, default_value_t = 16)]
    mrt_dir_concurrency: usize,

    #[arg(long, default_value = "rrc00")]
    collector: String,

    #[arg(long, default_value = "bgp_updates")]
    metric_name: String,

    #[arg(long, default_value = "/tmp/experiment1_planner_out")]
    planner_out: PathBuf,

    #[arg(long, default_value_t = 3)]
    settle_secs: u64,

    #[arg(long, default_value = "target/release/asap-planner")]
    planner_bin: PathBuf,

    #[arg(long, default_value = ".")]
    repo_root: PathBuf,

    /// Where to write the JSON results (one row per query; latest measured run summary).
    #[arg(long, default_value = "/tmp/experiment1_bgpsketch_results.json")]
    out: PathBuf,

    /// Directory for CSV artifacts.
    #[arg(long, default_value = "/tmp/experiment1_artifacts")]
    out_dir: PathBuf,

    /// Number of unreported warm-up serving executions per query.
    #[arg(long, default_value_t = 1)]
    warmups: usize,

    /// Number of measured serving executions per query.
    #[arg(long, default_value_t = 5)]
    repetitions: usize,

    /// If set, override CountMinSketch/CountMinSketchWithHeap width in the planner output before ingest.
    #[arg(long)]
    override_cms_width: Option<u64>,

    /// Override CMS width for aggregations whose `labels.aggregated` contains LABEL.
    /// Repeat as needed, for example: --override-cms-width-by-label as_edge=32768.
    #[arg(long = "override-cms-width-by-label", value_name = "LABEL=WIDTH")]
    override_cms_width_by_label: Vec<String>,

    /// If set, override CountMinSketch/CountMinSketchWithHeap depth in the planner output before ingest.
    #[arg(long)]
    override_cms_depth: Option<u64>,

    /// If set, raise CountMinSketchWithHeap heapsize to at least this value before ingest.
    #[arg(long)]
    override_heap_size: Option<u64>,

    /// Enable the SQL accuracy-constrained greedy physical selector.
    #[arg(long, default_value_t = false)]
    sql_greedy: bool,

    #[arg(long, default_value_t = 0.01)]
    sql_max_error: f64,

    #[arg(long, default_value_t = 0.01)]
    sql_max_failure_probability: f64,
}

#[derive(Deserialize, Clone)]
struct QueryDef {
    id: String,
    #[serde(default)]
    family: String,
    #[serde(default)]
    question: String,
    sql: String,
}

struct Prepared {
    def: QueryDef,
    group_id: u64,
    range_ms: i64,
    time_secs: f64,
}

#[derive(Serialize)]
struct RawRunRow {
    workload: String,
    query_id: String,
    run_kind: String,
    repetition: usize,
    status: String,
    latency_ms: Option<f64>,
    cpu_ms: Option<f64>,
    rss_before_bytes: Option<u64>,
    rss_peak_bytes: Option<u64>,
    query_workspace_rss_delta_bytes: Option<u64>,
    result_json: Option<String>,
    error: Option<String>,
}

#[derive(Serialize)]
struct ResultRow {
    id: String,
    family: String,
    question: String,
    sql: String,
    plan_status: String,
    serve_status: String,
    latency_ms: Option<f64>,
    cpu_ms: Option<f64>,
    result_json: Option<serde_json::Value>,
    error: Option<String>,
}

fn read_rusage() -> (i64, f64) {
    unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        #[cfg(target_os = "macos")]
        let peak_rss_kb = usage.ru_maxrss / 1024;
        #[cfg(not(target_os = "macos"))]
        let peak_rss_kb = usage.ru_maxrss;
        let cpu_ms = (usage.ru_utime.tv_sec as f64 * 1000.0
            + usage.ru_utime.tv_usec as f64 / 1000.0)
            + (usage.ru_stime.tv_sec as f64 * 1000.0 + usage.ru_stime.tv_usec as f64 / 1000.0);
        (peak_rss_kb, cpu_ms)
    }
}

fn override_sketch_parameters_in_streaming_config(
    path: &std::path::Path,
    width: Option<u64>,
    width_by_label_specs: &[String],
    depth: Option<u64>,
    heap_size: Option<u64>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut width_by_label = HashMap::new();
    for spec in width_by_label_specs {
        let (label, raw_width) = spec.split_once('=').ok_or_else(|| {
            format!("invalid --override-cms-width-by-label '{spec}'; expected LABEL=WIDTH")
        })?;
        if label.is_empty() {
            return Err("CMS width override label cannot be empty".into());
        }
        let parsed_width = raw_width.parse::<u64>().map_err(|_| {
            format!("invalid CMS width in '{spec}'; WIDTH must be a positive integer")
        })?;
        if parsed_width == 0 {
            return Err(format!("invalid CMS width in '{spec}'; WIDTH must be positive").into());
        }
        if width_by_label
            .insert(label.to_string(), parsed_width)
            .is_some()
        {
            return Err(format!("duplicate CMS width override for label '{label}'").into());
        }
    }

    if width.is_none() && width_by_label.is_empty() && depth.is_none() && heap_size.is_none() {
        return Ok(());
    }
    let text = std::fs::read_to_string(path)?;
    let mut value: serde_yaml::Value = serde_yaml::from_str(&text)?;
    let mut changed = 0usize;
    if let Some(aggs) = value
        .get_mut("aggregations")
        .and_then(|v| v.as_sequence_mut())
    {
        for agg in aggs {
            let agg_type = agg
                .get("aggregationType")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if agg_type != "CountMinSketch" && agg_type != "CountMinSketchWithHeap" {
                continue;
            }
            let label_width = agg
                .get("labels")
                .and_then(|v| v.get("aggregated"))
                .and_then(|v| v.as_sequence())
                .and_then(|labels| {
                    labels.iter().find_map(|label| {
                        label
                            .as_str()
                            .and_then(|name| width_by_label.get(name).copied())
                    })
                });
            if let Some(params) = agg.get_mut("parameters").and_then(|v| v.as_mapping_mut()) {
                // A label-specific width takes precedence over the global width.
                if let Some(w) = label_width.or(width) {
                    params.insert(
                        serde_yaml::Value::String("width".to_string()),
                        serde_yaml::Value::Number(w.into()),
                    );
                    changed += 1;
                }
                if let Some(d) = depth {
                    params.insert(
                        serde_yaml::Value::String("depth".to_string()),
                        serde_yaml::Value::Number(d.into()),
                    );
                    changed += 1;
                }
                if agg_type == "CountMinSketchWithHeap" {
                    if let Some(h) = heap_size {
                        let key = serde_yaml::Value::String("heapsize".to_string());
                        let current = params.get(&key).and_then(|v| v.as_u64()).unwrap_or(0);
                        if h > current {
                            params.insert(key, serde_yaml::Value::Number(h.into()));
                            changed += 1;
                        }
                    }
                }
            }
        }
    }
    std::fs::write(path, serde_yaml::to_string(&value)?)?;
    println!(
        "Overrode sketch parameters in {} ({} parameter updates)",
        path.display(),
        changed
    );
    Ok(())
}

fn current_rss_bytes() -> Option<u64> {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    let kib = text.trim().parse::<u64>().ok()?;
    Some(kib * 1024)
}

fn run_query_with_rss_sample(
    engine: &SimpleEngine,
    sql: String,
    time_secs: f64,
) -> (
    Option<(promql_utilities::data_model::KeyByLabelNames, QueryResult)>,
    f64,
    f64,
    Option<u64>,
    Option<u64>,
    Option<u64>,
) {
    let rss_before = current_rss_bytes();
    let stop = Arc::new(AtomicBool::new(false));
    let peak = Arc::new(std::sync::atomic::AtomicU64::new(rss_before.unwrap_or(0)));
    let stop_for_thread = stop.clone();
    let peak_for_thread = peak.clone();
    let sampler = std::thread::spawn(move || {
        while !stop_for_thread.load(Ordering::Relaxed) {
            if let Some(rss) = current_rss_bytes() {
                let mut old = peak_for_thread.load(Ordering::Relaxed);
                while rss > old {
                    match peak_for_thread.compare_exchange(
                        old,
                        rss,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => break,
                        Err(v) => old = v,
                    }
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    });

    let (_, cpu_before) = read_rusage();
    let t0 = Instant::now();
    let result = engine.handle_query(sql, time_secs);
    let latency_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let (_, cpu_after) = read_rusage();
    stop.store(true, Ordering::Relaxed);
    let _ = sampler.join();
    if let Some(rss) = current_rss_bytes() {
        let mut old = peak.load(Ordering::Relaxed);
        while rss > old {
            match peak.compare_exchange(old, rss, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(v) => old = v,
            }
        }
    }
    let rss_peak = {
        let v = peak.load(Ordering::Relaxed);
        if v == 0 {
            None
        } else {
            Some(v)
        }
    };
    let rss_delta = match (rss_before, rss_peak) {
        (Some(b), Some(p)) => Some(p.saturating_sub(b)),
        _ => None,
    };
    (
        result,
        latency_ms,
        cpu_after - cpu_before,
        rss_before,
        rss_peak,
        rss_delta,
    )
}

fn parse_datetime_ms(s: &str) -> Option<i64> {
    use chrono::NaiveDateTime;
    NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
        .ok()
        .map(|dt| dt.and_utc().timestamp_millis())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();

    let queries_raw = std::fs::read_to_string(&args.queries)?;
    let defs: Vec<QueryDef> = serde_json::from_str(&queries_raw)?;
    if defs.is_empty() {
        return Err("no queries in --queries file".into());
    }

    // ---- Recover each query's own (t0, t1) window from its literal SQL,
    // the same extractor the real recognizer/planner use - nothing here is
    // invented or externally supplied. ----
    let mut prepared: Vec<Prepared> = Vec::new();
    let mut skipped: Vec<(String, String)> = Vec::new();
    let mut group_id: u64 = 1;
    for def in &defs {
        let t0 = extract_ts_bound(&def.sql, ">=");
        let t1 = extract_ts_bound(&def.sql, "<");
        match (
            t0.as_deref().and_then(parse_datetime_ms),
            t1.as_deref().and_then(parse_datetime_ms),
        ) {
            (Some(t0_ms), Some(t1_ms)) if t1_ms > t0_ms => {
                prepared.push(Prepared {
                    def: def.clone(),
                    group_id,
                    range_ms: t1_ms - t0_ms,
                    time_secs: t1_ms as f64 / 1000.0,
                });
                group_id += 1;
            }
            _ => skipped.push((
                def.id.clone(),
                "could not extract a literal [t0, t1) window from SQL".to_string(),
            )),
        }
    }
    println!(
        "=== {} quer{} with an extractable window ({} skipped) ===",
        prepared.len(),
        if prepared.len() == 1 { "y" } else { "ies" },
        skipped.len()
    );
    for (id, reason) in &skipped {
        println!("  SKIP {id}: {reason}");
    }

    // ---- Step 1: build planner input (one query_group per query, using
    // that query's own natural window as its repetition_delay_ms) and run
    // the real planner. ----
    let mut query_groups_yaml = String::new();
    for p in &prepared {
        query_groups_yaml.push_str(&format!(
            "  - id: {}\n    repetition_delay_ms: {}\n    controller_options:\n      accuracy_sla: 0.99\n      latency_sla: 100.0\n    queries:\n      - {:?}\n",
            p.group_id, p.range_ms, p.def.sql,
        ));
    }
    let planner_input = format!(
        "tables:\n  - name: {metric}\n    time_column: timestamp\n    value_columns: []\n    metadata_columns: [operation, prefix, peer_ip, peer_asn, as_path, origin, next_hop, local_pref, med, communities, atomic, aggr_asn, aggr_ip, collector, source_file]\n\nquery_groups:\n{groups}\naggregate_cleanup:\n  policy: read_based\n",
        metric = args.metric_name,
        groups = query_groups_yaml,
    );

    std::fs::create_dir_all(&args.planner_out)?;
    let planner_input_path = args.planner_out.join("planner_input.yaml");
    std::fs::write(&planner_input_path, &planner_input)?;

    const PLANNER_INGESTION_INTERVAL_MS: i64 = 60_000;
    println!(
        "=== Running real planner on {} quer{} ===",
        prepared.len(),
        if prepared.len() == 1 { "y" } else { "ies" }
    );
    let mut planner_command = std::process::Command::new(&args.planner_bin);
    planner_command.args([
        "--query-language",
        "sql",
        "--input_config",
        planner_input_path.to_str().unwrap(),
        "--output_dir",
        args.planner_out.join("out").to_str().unwrap(),
        "--data-ingestion-interval-ms",
        &PLANNER_INGESTION_INTERVAL_MS.to_string(),
        "--streaming_engine",
        "precompute",
    ]);
    if args.sql_greedy {
        planner_command.args([
            "--sql-greedy",
            "--sql-max-error",
            &args.sql_max_error.to_string(),
            "--sql-max-failure-probability",
            &args.sql_max_failure_probability.to_string(),
        ]);
    }
    let planner_status = planner_command.current_dir(&args.repo_root).status()?;
    if !planner_status.success() {
        return Err(format!("planner exited with {planner_status}").into());
    }

    let streaming_config_path = args.planner_out.join("out/streaming_config.yaml");
    let inference_config_path = args.planner_out.join("out/inference_config.yaml");
    override_sketch_parameters_in_streaming_config(
        &streaming_config_path,
        args.override_cms_width,
        &args.override_cms_width_by_label,
        args.override_cms_depth,
        args.override_heap_size,
    )?;
    let inference_config =
        read_inference_config(inference_config_path.to_str().unwrap(), QueryLanguage::sql)?;
    println!("Planner registered {} query_config(s) for {} submitted queries (a query can register 0 - punted - or several - multi-aggregate splits)", inference_config.query_configs.len(), prepared.len());
    // NOTE: query_configs.query holds the planner's *rewritten* surrogate,
    // not the original submitted text, and multi-aggregate queries register
    // several query_configs each - so there's no reliable 1:1 text match
    // back to which submitted query got planned from this batched run alone.
    // Per-query planning status (PLANNED/PUNTED) is authoritative from
    // .bench_work/ground_truth_input.json (each query planned there in
    // isolation, one query per planner invocation) - merge plan_status from
    // there, not from this file.

    let cleanup_policy = inference_config.cleanup_policy;
    let streaming_config = Arc::new(read_streaming_config(
        streaming_config_path.to_str().unwrap(),
        &inference_config,
    )?);

    // ---- Step 2: real historical ingest ----
    let concrete_store = Arc::new(SimpleMapStore::new_with_strategy(
        streaming_config.clone(),
        cleanup_policy,
        LockStrategy::PerKey,
    ));
    let store: Arc<dyn query_engine_rust::stores::Store> = concrete_store.clone();

    let mut distinct_ranges: Vec<i64> = prepared.iter().map(|p| p.range_ms).collect();
    distinct_ranges.sort_unstable();
    distinct_ranges.dedup();
    let query_engines: std::collections::HashMap<i64, SimpleEngine> = distinct_ranges
        .iter()
        .map(|&range_ms| {
            let engine = SimpleEngine::new(
                store.clone(),
                inference_config.clone(),
                streaming_config.clone(),
                range_ms as u64,
                QueryLanguage::sql,
            );
            (range_ms, engine)
        })
        .collect();

    // MrtBatchDirectoryIngestSource processes files with
    // buffer_unordered(concurrency) - files complete in whatever order
    // finishes first, not chronological (or even submission) order. The
    // per-group watermark (worker.rs) advances off of whatever arrives,
    // regardless of source file, so a later-dated file's data completing
    // before an earlier-dated file's (likely across thousands of files at
    // real concurrency, especially once per-file processing time varies
    // under load - directly observed this session swinging from ~90% to
    // 645% CPU) pushes the watermark ahead, and a 5s allowed_lateness_ms
    // then drops the earlier file's legitimate data once it finally
    // arrives. Confirmed against real data: q001's plain count(*) for one
    // real day came back at 9.17M against ClickHouse's real 144.85M, an
    // ~15.8x undercount, with the original Drop/5s config.
    //
    // Two things were tried and reverted before this:
    //   1. ForwardToStore + 24h allowed_lateness_ms + disabled wall-clock
    //      grace: OOM-killed a 576-file/2-day validation run within 3
    //      minutes (system swap already high, went to 13.2/14.3GB) -
    //      keeping panes alive that long, and firing ForwardToStore's
    //      per-sample fresh-accumulator path that often, is real
    //      unbounded-ish memory growth.
    //   2. ForwardToStore + 30 min lateness + 30 min wall-clock grace:
    //      didn't OOM, but crashed serving q001 with "Spatial queries
    //      should have exactly 1 precompute per key: left: 485001, right:
    //      1" - ForwardToStore creates one standalone store entry per late
    //      sample rather than merging into a running accumulator, and the
    //      spatial (non-windowed) query serve path asserts exactly one
    //      entry per key rather than merging several. Fine as a rare
    //      genuine-edge-case fallback; wrong as the primary mechanism for
    //      reconciling systematic out-of-order concurrent ingest. Actually
    //      fixing that would mean changing what "exactly 1 precompute per
    //      key" means in engines/simple_engine/mod.rs - real engine
    //      surgery, not something to do unreviewed.
    //
    // Root cause is the out-of-order *arrival*, not the lateness policy
    // guarding against it - so fix that instead: run this harness with
    // --mrt-dir-concurrency 1. With exactly one file in flight at a time,
    // each file's samples are sent to the worker strictly in the sorted
    // (chronological) order files are discovered in, so the watermark can
    // never jump ahead of not-yet-processed earlier data. allowed_lateness_ms
    // stays at a small, non-zero margin (not the original bare 5s) purely
    // as insurance against ordinary async/channel jitter within one
    // file's own batches, not for inter-file reordering, which no longer
    // happens. Both Drop and ForwardToStore already behave correctly
    // (and identically, since "late" is now a rare genuine edge case
    // rather than the common case) under this scheme - Drop kept as the
    // simpler, already-proven path.
    let engine_config = PrecomputeEngineConfig {
        num_workers: 8,
        allowed_lateness_ms: 30_000,
        max_buffer_per_series: 50_000,
        flush_interval_ms: 200,
        channel_buffer_size: 20_000,
        pass_raw_samples: false,
        raw_mode_aggregation_id: 0,
        late_data_policy: LateDataPolicy::Drop,
        wall_clock_grace_period_ms: 30_000,
    };
    let output_sink = Arc::new(StoreOutputSink::new(store.clone()));
    println!(
        "Merging {} computed label(s) and {} derived-value stream(s) the planner auto-detected",
        streaming_config.computed_label_cols.len(),
        streaming_config.derived_value_cols.len()
    );
    // Historical files must reach the event-time watermark in chronological
    // order. Parallel file decoding completes out of order and makes valid
    // earlier rows look late, so accepting a larger value here silently
    // produces incomplete benchmark state. Keep the CLI flag for command-line
    // compatibility, but enforce the only correct value for this harness.
    if args.mrt_dir_concurrency != 1 {
        eprintln!(
            "experiment1_eval: overriding --mrt-dir-concurrency {} to 1 to preserve chronological event-time ingest",
            args.mrt_dir_concurrency
        );
    }
    let source: Box<dyn IngestSource> = Box::new(MrtBatchDirectoryIngestSource::new(
        MrtBatchDirectoryIngestConfig {
            dir_path: args.mrt_dir.clone(),
            metric_name: args.metric_name.clone(),
            collector: args.collector.clone(),
            computed_label_cols: streaming_config.computed_label_cols.clone(),
            stateful_transitions: streaming_config.stateful_transitions.clone(),
            derived_value_cols: streaming_config.derived_value_cols.clone(),
            batch_size: 5000,
            concurrency: 1,
            pace_interval_ms: None,
            flush_per_file: false,
            query_ack_dir: None,
            query_ack_timeout_ms: 30 * 60 * 1000,
            max_files: None,
            derived_event_journal: None,
        },
    ));
    let sources: Vec<Box<dyn IngestSource>> = vec![source];
    let engine = query_engine_rust::precompute_engine::PrecomputeEngine::new(
        engine_config,
        streaming_config.clone(),
        output_sink,
        sources,
    );

    println!("=== Ingesting {} ===", args.mrt_dir);
    let (rss_before_kb, cpu_before_ms) = read_rusage();
    let ingest_start = Instant::now();

    let precompute_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?;
    let run_handle = precompute_rt.spawn(async move { engine.run().await });
    let ingest_result = run_handle.await;
    std::mem::forget(precompute_rt);
    match ingest_result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return Err(format!("ingest source error: {e}").into()),
        Err(e) => return Err(format!("ingest task panicked: {e}").into()),
    }

    tokio::time::sleep(std::time::Duration::from_secs(args.settle_secs)).await;

    let ingest_wall_ms = ingest_start.elapsed().as_millis();
    let (rss_after_kb, cpu_after_ms) = read_rusage();
    println!(
        "Ingest complete: {}ms wall, {:.0}ms CPU, peak RSS {}KB -> {}KB",
        ingest_wall_ms,
        cpu_after_ms - cpu_before_ms,
        rss_before_kb,
        rss_after_kb,
    );

    // ---- Step 3: serve every query, real recognizer/matcher, timed ----
    println!(
        "\n=== Serving {} quer{} ===",
        prepared.len(),
        if prepared.len() == 1 { "y" } else { "ies" }
    );

    std::fs::create_dir_all(&args.out_dir)?;
    let workload_name = args
        .queries
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("workload")
        .to_string();
    let raw_runs_path = args.out_dir.join("raw_bgpsketch_runs.csv");
    let mut raw_writer = csv::Writer::from_path(&raw_runs_path)?;

    let mut rows: Vec<ResultRow> = Vec::new();
    let mut raw_rows: Vec<RawRunRow> = Vec::new();
    for p in &prepared {
        let query_engine = query_engines
            .get(&p.range_ms)
            .expect("engine for this range built above");

        for warmup_idx in 0..args.warmups {
            let (result, latency_ms, cpu_ms, rss_before, rss_peak, rss_delta) =
                run_query_with_rss_sample(query_engine, p.def.sql.clone(), p.time_secs);
            let (serve_status, result_json) = match &result {
                Some((_, QueryResult::Vector(v))) => {
                    ("OK".to_string(), serde_json::to_value(v).ok())
                }
                Some((_, QueryResult::Matrix(m))) => {
                    ("OK".to_string(), serde_json::to_value(m).ok())
                }
                None => ("NONE".to_string(), None),
            };
            println!(
                "{:<8} {:<26} warmup{} {:>10.2}ms  {:>8.2}ms cpu  {}",
                p.def.id,
                p.def.family,
                warmup_idx + 1,
                latency_ms,
                cpu_ms,
                serve_status
            );
            raw_rows.push(RawRunRow {
                workload: workload_name.clone(),
                query_id: p.def.id.clone(),
                run_kind: "warmup".to_string(),
                repetition: warmup_idx + 1,
                status: serve_status,
                latency_ms: Some(latency_ms),
                cpu_ms: Some(cpu_ms),
                rss_before_bytes: rss_before,
                rss_peak_bytes: rss_peak,
                query_workspace_rss_delta_bytes: rss_delta,
                result_json: result_json
                    .as_ref()
                    .and_then(|v| serde_json::to_string(v).ok()),
                error: None,
            });
        }

        let mut last_status = "NONE".to_string();
        let mut last_json = None;
        let mut last_latency = None;
        let mut last_cpu = None;
        for rep_idx in 0..args.repetitions {
            let (result, latency_ms, cpu_ms, rss_before, rss_peak, rss_delta) =
                run_query_with_rss_sample(query_engine, p.def.sql.clone(), p.time_secs);
            let (serve_status, result_json) = match &result {
                Some((_, QueryResult::Vector(v))) => {
                    ("OK".to_string(), serde_json::to_value(v).ok())
                }
                Some((_, QueryResult::Matrix(m))) => {
                    ("OK".to_string(), serde_json::to_value(m).ok())
                }
                None => ("NONE".to_string(), None),
            };
            println!(
                "{:<8} {:<26} measured{} {:>10.2}ms  {:>8.2}ms cpu  rss_delta={:?}  {}",
                p.def.id,
                p.def.family,
                rep_idx + 1,
                latency_ms,
                cpu_ms,
                rss_delta,
                serve_status
            );
            raw_rows.push(RawRunRow {
                workload: workload_name.clone(),
                query_id: p.def.id.clone(),
                run_kind: "measured".to_string(),
                repetition: rep_idx + 1,
                status: serve_status.clone(),
                latency_ms: Some(latency_ms),
                cpu_ms: Some(cpu_ms),
                rss_before_bytes: rss_before,
                rss_peak_bytes: rss_peak,
                query_workspace_rss_delta_bytes: rss_delta,
                result_json: result_json
                    .as_ref()
                    .and_then(|v| serde_json::to_string(v).ok()),
                error: None,
            });
            last_status = serve_status;
            last_json = result_json;
            last_latency = Some(latency_ms);
            last_cpu = Some(cpu_ms);
        }

        rows.push(ResultRow {
            id: p.def.id.clone(),
            family: p.def.family.clone(),
            question: p.def.question.clone(),
            sql: p.def.sql.clone(),
            plan_status: "SEE_PLANNER_OUTPUT".to_string(),
            serve_status: last_status,
            latency_ms: last_latency,
            cpu_ms: last_cpu,
            result_json: last_json,
            error: None,
        });
    }
    for (id, reason) in &skipped {
        let def = defs.iter().find(|d| &d.id == id).cloned();
        rows.push(ResultRow {
            id: id.clone(),
            family: def.as_ref().map(|d| d.family.clone()).unwrap_or_default(),
            question: def.as_ref().map(|d| d.question.clone()).unwrap_or_default(),
            sql: def.map(|d| d.sql).unwrap_or_default(),
            plan_status: "SKIPPED".to_string(),
            serve_status: "SKIPPED".to_string(),
            latency_ms: None,
            cpu_ms: None,
            result_json: None,
            error: Some(reason.clone()),
        });
        raw_rows.push(RawRunRow {
            workload: workload_name.clone(),
            query_id: id.clone(),
            run_kind: "skipped".to_string(),
            repetition: 0,
            status: "SKIPPED".to_string(),
            latency_ms: None,
            cpu_ms: None,
            rss_before_bytes: None,
            rss_peak_bytes: None,
            query_workspace_rss_delta_bytes: None,
            result_json: None,
            error: Some(reason.clone()),
        });
    }

    for row in &raw_rows {
        raw_writer.serialize(row)?;
    }
    raw_writer.flush()?;

    let diagnostics = concrete_store.diagnostic_info();
    let diagnostics_path = args.out_dir.join("store_diagnostics.json");
    std::fs::write(
        &diagnostics_path,
        serde_json::to_string_pretty(&diagnostics)?,
    )?;

    std::fs::write(&args.out, serde_json::to_string_pretty(&rows)?)?;
    println!(
        "\nWrote {} result row(s) to {}",
        rows.len(),
        args.out.display()
    );
    println!("Raw measured/warmup rows: {}", raw_runs_path.display());
    println!("Store diagnostics: {}", diagnostics_path.display());

    Ok(())
}
