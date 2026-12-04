# BGPronto local runner

This directory is a small command-line and Docker wrapper around the existing
ASAPQuery planner and BGP query engine. It does not reorganize or replace the
planner, ingestion, or serving code.

BGPronto reads workloads and MRT files from local paths. It does not upload
queries or routing data. Network access is used only if you run the example's
explicit fixture-download command or configure a ClickHouse fallback yourself.

## Quick start with Docker

Run these commands from the repository root:

```bash
docker build -f packaging/bgpronto/Dockerfile -t bgpronto .

mkdir -p "$PWD/bgpronto-run/plan" "$PWD/bgpronto-run/output"

docker run --rm \
  -v "$PWD/my-workload.yaml:/workspace/workload.yaml:ro" \
  -v "$PWD/bgpronto-run/plan:/workspace/plan" \
  bgpronto plan /workspace/workload.yaml /workspace/plan

docker run --rm -p 8088:8088 \
  -v "/path/to/mrt/files:/data:ro" \
  -v "$PWD/bgpronto-run/plan:/workspace/plan:ro" \
  -v "$PWD/bgpronto-run/output:/workspace/output" \
  bgpronto start /data /workspace/plan /workspace/output
```

The second container keeps running, watches `/data` for MRT files, and serves
queries at `http://localhost:8088/clickhouse/query`.

Submit a SQL file from another terminal:

```bash
docker run --rm --network host \
  -v "$PWD/query.sql:/workspace/query.sql:ro" \
  bgpronto query /workspace/query.sql http://localhost:8088
```

On Docker Desktop, use `http://host.docker.internal:8088` instead of
`http://localhost:8088` for that one-shot query container. You may also query
directly from the host:

```bash
curl --get --data-urlencode "query@query.sql" \
  http://localhost:8088/clickhouse/query
```

## Quick start without Docker

The wrapper can build and invoke the workspace binaries through Cargo:

```bash
./packaging/bgpronto/run.sh plan my-workload.yaml ./bgpronto-run/plan
./packaging/bgpronto/run.sh start /path/to/mrt/files \
  ./bgpronto-run/plan ./bgpronto-run/output
```

This requires Rust, Cargo, `protoc`, and the native build dependencies already
needed by the repository.

## Where files go

- Put private SQL in a workload YAML such as
  [`example/workload.yaml`](example/workload.yaml). It can remain anywhere on
  the local machine and be mounted read-only into Docker.
- Put MRT update files in one directory. That directory can also be mounted
  read-only.
- The planner writes `streaming_config.yaml`, `inference_config.yaml`,
  `logical_plan.json`, and `backend_routes.json` to the plan directory.
- The engine writes its generated `engine.yaml` and `query_engine.log` to the
  output directory. Maintained state is memory-only in this first package.
  Restarting the engine does not restore old state; it processes the mounted
  MRT files again from scratch.
- Query responses are returned by the HTTP endpoint. The `query` command
  prints the response to standard output, so callers can redirect it to any
  local file.

## Run the included example

The example uses three SQL queries and one small, official BGPKIT parser test
fixture. The fixture is downloaded only when requested and its SHA-256 digest
is checked before it is ingested.

Host:

```bash
./packaging/bgpronto/run.sh example
```

Docker:

```bash
mkdir -p "$PWD/bgpronto-example-run"
docker run --rm \
  -v "$PWD/bgpronto-example-run:/workspace/example-run" \
  bgpronto example /workspace/example-run
```

The command plans the workload, starts the engine, ingests the MRT fixture,
executes all three queries, and writes responses under
`bgpronto-example-run/results/` (or the directory supplied as the second
argument). See [`example/expected-output/README.md`](example/expected-output/README.md)
for the files and success conditions.

## Configuration

The following environment variables change wrapper behavior:

| Variable | Default | Meaning |
| --- | --- | --- |
| `BGPRONTO_HTTP_PORT` | `8088` | Query server port. |
| `BGPRONTO_COLLECTOR` | `rrc00` | Collector label attached to MRT records. |
| `BGPRONTO_INGEST_INTERVAL_MS` | `300000` | Planner and engine interval in milliseconds. |
| `BGPRONTO_MRT_POLL_INTERVAL_MS` | `30000` | How often to look for new MRT files. |
| `BGPRONTO_FORWARD_UNSUPPORTED` | `false` | Forward unsupported queries to ClickHouse. |
| `BGPRONTO_CLICKHOUSE_URL` | `http://127.0.0.1:8123` | ClickHouse HTTP URL used when forwarding is enabled. |
| `BGPRONTO_CLICKHOUSE_DATABASE` | `default` | ClickHouse database. |

If `BGPRONTO_FORWARD_UNSUPPORTED=true`, the engine checks that ClickHouse is
reachable during startup. This mode is optional; the included example needs no
ClickHouse instance.

## Current boundary

This package deliberately wraps the working implementation rather than
cleaning it. The future upstream split is documented in
[`UPSTREAMING.md`](UPSTREAMING.md), with the current-main comparison in
[`UPSTREAM_COMPARISON.md`](UPSTREAM_COMPARISON.md). The detailed audit is split
between the exhaustive [`UPSTREAM_FILE_STATUS.md`](UPSTREAM_FILE_STATUS.md)
and the readable
[`UPSTREAM_FUNCTION_COMPARISON.md`](UPSTREAM_FUNCTION_COMPARISON.md). A second
copy with beginner-facing explanations of why each change exists is in
[`UPSTREAM_FUNCTION_COMPARISON_PLAIN.md`](UPSTREAM_FUNCTION_COMPARISON_PLAIN.md).
For a capability-first explanation that follows BGP data from MRT ingestion
through planning and query serving, read
[`BGPRONTO_FUNCTIONAL_CHANGES.md`](BGPRONTO_FUNCTIONAL_CHANGES.md).

