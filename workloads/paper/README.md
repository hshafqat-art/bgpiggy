# Paper workloads

This directory contains the five recurring BGP workloads used in the BGPronto
paper. The checked-in files under `frozen/` contain 12 base query shapes each.

## Workload contents

| Workload | Focus | Query IDs |
| --- | --- | --- |
| W1 | Core counts, rankings, and distinct aggregates | q001, q003, q007, q010, q011, q026, q027, q034, q054, q029, q095, q002 |
| W2 | Stateless BGP derivations | q009, q017, q019, q033, q035, q045, q047, q068, q096, q101, q115, q174 |
| W3 | Stateful and composed analyses | q078, q083, q087, q113, q114, q128, q129, q133, q139, q156, q188, q191 |
| W4 | Mixed dashboard analyses | q001, q003, q007, q009, q013, q018, q022, q026, q039, q063, q121, q139 |
| W5 | Public operational dashboard shapes | q501--q512 |

The `sources/` directory preserves the query collections from which these
shapes were selected. The `tools/` directory preserves the scripts that built
and instantiated the workloads.

## How the paper instantiated each workload

The paper did not hard-code four arbitrary prefixes or ASNs. It selected four
active resource profiles from the first eight MRT files of the trace. Each
profile contains an origin ASN, prefix, peer ASN, and peer IP. The selection is
deterministic for a fixed input trace.

Run the selector with the same January 2, 2024 `rrc00` files:

```bash
python3 workloads/paper/tools/select_active_resources.py \
  --input-dir /path/to/rrc00/files \
  --max-files 8 \
  --count 4 \
  --output /tmp/bgpronto-resources.json
```

The selector requires `bgpdump` on `PATH`. It uses the first eight files in
lexicographic order.

Expand a base workload into 48 concrete panels:

```bash
python3 workloads/paper/tools/prepare_resource_diverse_workload.py \
  --workload workloads/paper/frozen/w1_core_12shapes.yaml \
  --resources /tmp/bgpronto-resources.json \
  --count 4 \
  --output /tmp/w1_core_48panels.yaml
```

Repeat the expansion for W2--W5. The tool binds each query to the resource
dimension declared by its `profile_scope` field.

## Rebuild the frozen base files

The following command rebuilds W1, W2, W3, and W5 from the checked-in source
queries:

```bash
python3 workloads/paper/tools/prepare_main_workload_suite.py \
  --repo-root . \
  --output-dir /tmp/bgpronto-workloads
```

W4 is based on `sources/w4_base_workload_original.yaml`. Its frozen copy only
changes the trace to the six-hour paper interval and records the four-profile,
four-dashboard evaluation contract.

## Paper execution count

Each base workload has two one-minute queries, nine five-minute queries, and
one fifteen-minute query. Over six hours, four resource profiles produce 5,568
panel executions per dashboard copy. Four concurrent copies produce 22,272
executions per workload.

MRT files and query results are not included. MRT archives are large and the
release should not place them under Git.
