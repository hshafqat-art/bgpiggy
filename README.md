# BGPiggy

BGPiggy accelerates recurring SQL analysis over BGP update streams. It reads
MRT announcements and withdrawals, derives reusable BGP values, maintains
exact aggregates or sketches, and answers supported queries from shared state.
Unsupported queries can use an exact ClickHouse backend.

## Paper workloads

[`workloads/paper/`](workloads/paper/) contains the five workloads used in the
paper:

- W1: core counts, rankings, and distinct aggregates;
- W2: stateless BGP derivations;
- W3: stateful and composed analyses;
- W4: a mixed workload;
- W5: panels based on public operational dashboards.

Each workload contains 12 base query shapes. The paper selected four active
resource profiles from eight MRT files and instantiated every shape
for the appropriate prefix, origin, or peer. This produced 48 queries per
workload. 

## Repository layout

- `asap-common/`: shared query, configuration, and state types;
- `asap-planner-rs/`: SQL analysis and workload planning;
- `asap-query-engine/`: MRT ingestion, maintained state, and query serving;
- `bgp-enrichment/`: BGP-specific derived values;
- `packaging/bgpronto/`: the public runner, Dockerfile, example, and design notes;
- `workloads/paper/`: W1--W5 and the workload preparation tools.

