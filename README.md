# BGPronto

BGPronto accelerates recurring SQL analysis over BGP update streams. It reads
MRT announcements and withdrawals, derives reusable BGP values, maintains
exact aggregates or sketches, and answers supported queries from shared state.
Unsupported queries can use an exact ClickHouse backend.

This directory is a local release snapshot. It contains the current BGPronto
implementation, a Docker and command-line wrapper, a runnable example, and the
five paper workload definitions. It does not contain MRT archives, experiment
outputs, private queries, or machine-specific configuration.

## Quick start

Run the packaged example from the repository root:

```bash
./packaging/bgpronto/run.sh example
```

Or build and run it with Docker:

```bash
docker build -f packaging/bgpronto/Dockerfile -t bgpronto .
mkdir -p "$PWD/bgpronto-example-run"
docker run --rm \
  -v "$PWD/bgpronto-example-run:/workspace/example-run" \
  bgpronto example /workspace/example-run
```

The example downloads one pinned public MRT test fixture, checks its SHA-256
digest, plans three queries, ingests the file, serves the queries, and compares
their results with checked-in expected output.

For a private workload and local MRT directory, follow
[`packaging/bgpronto/README.md`](packaging/bgpronto/README.md). Queries and MRT
data remain on the local machine unless the user explicitly configures an
external backend.

## Paper workloads

[`workloads/paper/`](workloads/paper/) contains the five workloads used in the
paper:

- W1: core counts, rankings, and distinct aggregates;
- W2: stateless BGP derivations;
- W3: stateful and composed analyses;
- W4: a mixed workload;
- W5: panels based on public operational dashboards.

Each workload contains 12 base query shapes. The paper selected four active
resource profiles from the first eight MRT files and instantiated every shape
for the appropriate prefix, origin, or peer. This produced 48 panels per
workload. Four concurrent dashboard copies produced 22,272 executions during
each six-hour run. The directory includes the frozen base workloads, their
source queries, and the deterministic selection and expansion tools.

## Repository layout

- `asap-common/`: shared query, configuration, and state types;
- `asap-planner-rs/`: SQL analysis and workload planning;
- `asap-query-engine/`: MRT ingestion, maintained state, and query serving;
- `bgp-enrichment/`: BGP-specific derived values;
- `packaging/bgpronto/`: the public runner, Dockerfile, example, and design notes;
- `workloads/paper/`: W1--W5 and the workload preparation tools.

## Status

BGPronto is a research prototype. The package currently focuses on BGP update
streams. It does not yet accelerate RIB-state queries, persist maintained state
across restarts, or implement every ClickHouse SQL expression. See
[`packaging/bgpronto/BGPRONTO_FUNCTIONAL_CHANGES.md`](packaging/bgpronto/BGPRONTO_FUNCTIONAL_CHANGES.md)
for the main additions over ASAPQuery.

The code is released under the license in [`LICENSE`](LICENSE). Snapshot
lineage is recorded in [`SOURCE_SNAPSHOT.md`](SOURCE_SNAPSHOT.md). The checks
run on this snapshot, including two existing failing engine tests, are recorded
in [`VALIDATION.md`](VALIDATION.md).
