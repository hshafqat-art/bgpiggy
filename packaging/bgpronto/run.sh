#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="${BGPRONTO_REPO_ROOT:-$(cd "$SCRIPT_DIR/../.." && pwd -P)}"
CALLER_DIR="$PWD"

usage() {
  cat <<'USAGE'
BGPronto local runner

Usage:
  run.sh plan WORKLOAD_YAML [PLAN_DIR]
  run.sh start MRT_DIR [PLAN_DIR] [OUTPUT_DIR]
  run.sh query SQL_FILE [SERVER_URL]
  run.sh example [WORK_DIR]
  run.sh check

Commands:
  plan     Build a shared maintained-state plan for a SQL workload.
  start    Watch a directory of MRT files and serve planned queries.
  query    Submit one SQL file to a running BGPronto server.
  example  Download the pinned test fixture and run the complete example.
  check    Check local prerequisites without changing data.
USAGE
}

fail() {
  printf 'BGPronto: %s\n' "$*" >&2
  exit 1
}

absolute_file() {
  local path="$1"
  [[ -f "$path" ]] || fail "file not found: $path"
  local dir base
  dir="$(cd "$(dirname "$path")" && pwd -P)"
  base="$(basename "$path")"
  printf '%s/%s\n' "$dir" "$base"
}

absolute_dir() {
  local path="$1"
  mkdir -p "$path"
  (cd "$path" && pwd -P)
}

existing_dir() {
  local path="$1"
  [[ -d "$path" ]] || fail "directory not found: $path"
  (cd "$path" && pwd -P)
}

yaml_quote() {
  local value="${1//\'/\'\'}"
  printf "'%s'" "$value"
}

planner_command() {
  if command -v asap-planner >/dev/null 2>&1; then
    PLANNER=(asap-planner)
  elif [[ -f "$REPO_ROOT/Cargo.toml" ]] && command -v cargo >/dev/null 2>&1; then
    PLANNER=(cargo run --quiet --release --manifest-path "$REPO_ROOT/Cargo.toml" \
      -p asap_planner --bin asap-planner --)
  else
    fail "asap-planner was not found; use the Docker image or install Rust/Cargo"
  fi
}

engine_command() {
  if command -v query_engine_rust >/dev/null 2>&1; then
    ENGINE=(query_engine_rust)
  elif [[ -f "$REPO_ROOT/Cargo.toml" ]] && command -v cargo >/dev/null 2>&1; then
    ENGINE=(cargo run --quiet --release --manifest-path "$REPO_ROOT/Cargo.toml" \
      -p query_engine_rust --bin query_engine_rust --)
  else
    fail "query_engine_rust was not found; use the Docker image or install Rust/Cargo"
  fi
}

validate_plan() {
  local plan_dir="$1"
  local name
  for name in streaming_config.yaml inference_config.yaml logical_plan.json backend_routes.json; do
    [[ -s "$plan_dir/$name" ]] || fail "missing planner output: $plan_dir/$name"
  done
}

plan_workload() {
  local workload plan_dir
  workload="$(absolute_file "$1")"
  plan_dir="$(absolute_dir "${2:-$CALLER_DIR/bgpronto-output/plan}")"
  planner_command

  "${PLANNER[@]}" \
    --input_config "$workload" \
    --output_dir "$plan_dir" \
    --streaming_engine precompute \
    --query-language sql \
    --data-ingestion-interval-ms "${BGPRONTO_INGEST_INTERVAL_MS:-300000}" \
    --sql-workload-greedy \
    --sql-workload-max-cms-additive-error "${BGPRONTO_MAX_CMS_ADDITIVE_ERROR:-0.003}" \
    --sql-workload-max-cms-failure-probability "${BGPRONTO_MAX_CMS_FAILURE_PROBABILITY:-0.05}" \
    --sql-workload-max-hll-relative-std-error "${BGPRONTO_MAX_HLL_RELATIVE_STD_ERROR:-0.01}"

  validate_plan "$plan_dir"
  printf 'Plan ready: %s\n' "$plan_dir"
}

write_engine_config() {
  local mrt_dir="$1" plan_dir="$2" output_dir="$3" config_file="$4"
  local forward="${BGPRONTO_FORWARD_UNSUPPORTED:-false}"
  local ingest_type="mrt_directory"
  local ingest_location_key="dir_path"
  local ingest_location="$mrt_dir"
  local ingest_extra="  poll_interval_ms: ${BGPRONTO_MRT_POLL_INTERVAL_MS:-30000}"
  [[ "$forward" == "true" || "$forward" == "false" ]] || \
    fail "BGPRONTO_FORWARD_UNSUPPORTED must be true or false"

  # The bundled example is a finite, one-file run. Finite ingestion closes its
  # final time interval before the example queries execute. Normal `start`
  # invocations keep the directory-watching behavior used for live arrivals.
  if [[ -n "${BGPRONTO_SINGLE_MRT_FILE:-}" ]]; then
    ingest_type="mrt"
    ingest_location_key="path"
    ingest_location="$(absolute_file "$BGPRONTO_SINGLE_MRT_FILE")"
    ingest_extra=""
  fi

  cat >"$config_file" <<EOF
output_dir: $(yaml_quote "$output_dir")
log_level: $(yaml_quote "${BGPRONTO_LOG_LEVEL:-INFO}")
data_ingestion_interval_ms: ${BGPRONTO_INGEST_INTERVAL_MS:-300000}
streaming_engine: precompute

http_server:
  port: ${BGPRONTO_HTTP_PORT:-8088}

backend:
  type: clickhouse
  url: $(yaml_quote "${BGPRONTO_CLICKHOUSE_URL:-http://127.0.0.1:8123}")
  database: $(yaml_quote "${BGPRONTO_CLICKHOUSE_DATABASE:-default}")
  forward_unsupported_queries: $forward

store:
  lock_strategy: per-key
  persistence_dir: ''
  persist_derived_events: false

ingest:
  type: $ingest_type
  $ingest_location_key: $(yaml_quote "$ingest_location")
  metric_name: bgp_updates
  collector: $(yaml_quote "${BGPRONTO_COLLECTOR:-rrc00}")
  batch_size: ${BGPRONTO_BATCH_SIZE:-1000}
$ingest_extra

precompute_engine:
  num_workers: ${BGPRONTO_WORKERS:-4}
  allowed_lateness_ms: ${BGPRONTO_ALLOWED_LATENESS_MS:-5000}
  max_buffer_per_series: ${BGPRONTO_MAX_BUFFER_PER_SERIES:-10000}
  flush_interval_ms: ${BGPRONTO_FLUSH_INTERVAL_MS:-1000}
  channel_buffer_size: ${BGPRONTO_CHANNEL_BUFFER_SIZE:-10000}
  dump_precomputes: false
  wall_clock_grace_period_ms: ${BGPRONTO_WALL_CLOCK_GRACE_MS:-1000}

query_tracker:
  enabled: false
  observation_window_secs: 100

inference_config: $(yaml_quote "$plan_dir/inference_config.yaml")
streaming_config: $(yaml_quote "$plan_dir/streaming_config.yaml")
promsketch_config: null
EOF
}

start_engine() {
  local mrt_dir plan_dir output_dir config_file
  mrt_dir="$(existing_dir "$1")"
  plan_dir="$(existing_dir "${2:-$CALLER_DIR/bgpronto-output/plan}")"
  output_dir="$(absolute_dir "${3:-$CALLER_DIR/bgpronto-output/runtime}")"
  validate_plan "$plan_dir"
  config_file="$output_dir/engine.yaml"
  write_engine_config "$mrt_dir" "$plan_dir" "$output_dir" "$config_file"
  engine_command

  printf 'Watching MRT files in: %s\n' "$mrt_dir"
  printf 'Query endpoint: http://localhost:%s/clickhouse/query\n' \
    "${BGPRONTO_HTTP_PORT:-8088}"
  printf 'Runtime output: %s\n' "$output_dir"
  exec "${ENGINE[@]}" --config-file "$config_file"
}

submit_query() {
  local sql_file server_url
  sql_file="$(absolute_file "$1")"
  server_url="${2:-http://127.0.0.1:${BGPRONTO_HTTP_PORT:-8088}}"
  command -v curl >/dev/null 2>&1 || fail "curl is required for the query command"
  curl --fail-with-body --silent --show-error --get \
    --data-urlencode "query@$sql_file" \
    "${server_url%/}/clickhouse/query"
}

wait_for_url() {
  local url="$1" attempts="${2:-120}" i
  for ((i = 1; i <= attempts; i++)); do
    if curl --fail --silent "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  return 1
}

wait_for_ingest() {
  local log_file="$1" attempts="${2:-120}" i
  for ((i = 1; i <= attempts; i++)); do
    if [[ -f "$log_file" ]] && \
      grep -Eq "MRT directory ingest: .* elements|MRT ingest complete: .* elements ingested" "$log_file"; then
      return 0
    fi
    sleep 1
  done
  return 1
}

run_example() {
  local work_dir data_dir plan_dir output_dir results_dir port engine_pid query_file fixture
  local result_file expected_file
  work_dir="$(absolute_dir "${1:-$CALLER_DIR/bgpronto-example-run}")"
  data_dir="$(absolute_dir "$work_dir/data")"
  plan_dir="$(absolute_dir "$work_dir/plan")"
  output_dir="$(absolute_dir "$work_dir/output")"
  results_dir="$(absolute_dir "$work_dir/results")"
  port="${BGPRONTO_EXAMPLE_PORT:-18088}"

  "$SCRIPT_DIR/example/fetch-example-data.sh" "$data_dir"
  fixture="$data_dir/updates.20100227.1600.gz"
  plan_workload "$SCRIPT_DIR/example/workload.yaml" "$plan_dir"

  BGPRONTO_HTTP_PORT="$port" \
  BGPRONTO_COLLECTOR=rrc03 \
  BGPRONTO_SINGLE_MRT_FILE="$fixture" \
  BGPRONTO_MRT_POLL_INTERVAL_MS=250 \
  RUST_LOG=info \
    "$SCRIPT_DIR/run.sh" start "$data_dir" "$plan_dir" "$output_dir" \
    >"$output_dir/console.log" 2>&1 &
  engine_pid=$!

  cleanup_example() {
    if kill -0 "$engine_pid" >/dev/null 2>&1; then
      kill "$engine_pid" >/dev/null 2>&1 || true
      wait "$engine_pid" 2>/dev/null || true
    fi
  }
  trap cleanup_example EXIT INT TERM

  if ! wait_for_url "http://127.0.0.1:$port/clickhouse/ping" 180; then
    tail -80 "$output_dir/console.log" >&2 || true
    fail "example query server did not become ready"
  fi
  if ! wait_for_ingest "$output_dir/query_engine.log" 180; then
    tail -80 "$output_dir/console.log" >&2 || true
    fail "example MRT file was not ingested"
  fi

  sleep 2
  for query_file in "$SCRIPT_DIR"/example/queries/*.sql; do
    submit_query "$query_file" "http://127.0.0.1:$port" \
      >"$results_dir/$(basename "${query_file%.sql}").tsv"
  done

  cleanup_example
  trap - EXIT INT TERM

  for result_file in "$results_dir"/*.tsv; do
    [[ -s "$result_file" ]] || fail "example returned an empty result: $result_file"
    expected_file="$SCRIPT_DIR/example/expected-output/$(basename "$result_file")"
    [[ -s "$expected_file" ]] || fail "missing expected result: $expected_file"
    if ! cmp -s "$expected_file" "$result_file"; then
      diff -u "$expected_file" "$result_file" >&2 || true
      fail "example result did not match the pinned fixture: $result_file"
    fi
  done

  printf 'Example completed successfully.\n'
  printf 'Plan: %s\n' "$plan_dir"
  printf 'Results: %s\n' "$results_dir"
}

check_local() {
  local failed=0
  printf 'BGPronto package: %s\n' "$SCRIPT_DIR"
  if command -v asap-planner >/dev/null 2>&1; then
    printf 'planner: installed binary\n'
  elif [[ -f "$REPO_ROOT/Cargo.toml" ]] && command -v cargo >/dev/null 2>&1; then
    printf 'planner: Cargo workspace\n'
  else
    printf 'planner: missing\n' >&2
    failed=1
  fi
  if command -v query_engine_rust >/dev/null 2>&1; then
    printf 'engine: installed binary\n'
  elif [[ -f "$REPO_ROOT/Cargo.toml" ]] && command -v cargo >/dev/null 2>&1; then
    printf 'engine: Cargo workspace\n'
  else
    printf 'engine: missing\n' >&2
    failed=1
  fi
  command -v curl >/dev/null 2>&1 && printf 'curl: available\n' || {
    printf 'curl: missing\n' >&2
    failed=1
  }
  return "$failed"
}

command_name="${1:-}"
case "$command_name" in
  plan)
    [[ $# -ge 2 && $# -le 3 ]] || { usage >&2; exit 2; }
    plan_workload "$2" "${3:-}"
    ;;
  start)
    [[ $# -ge 2 && $# -le 4 ]] || { usage >&2; exit 2; }
    start_engine "$2" "${3:-}" "${4:-}"
    ;;
  query)
    [[ $# -ge 2 && $# -le 3 ]] || { usage >&2; exit 2; }
    submit_query "$2" "${3:-}"
    ;;
  example)
    [[ $# -le 2 ]] || { usage >&2; exit 2; }
    run_example "${2:-}"
    ;;
  check)
    [[ $# -eq 1 ]] || { usage >&2; exit 2; }
    check_local
    ;;
  -h|--help|help|'')
    usage
    ;;
  *)
    usage >&2
    fail "unknown command: $command_name"
    ;;
esac

