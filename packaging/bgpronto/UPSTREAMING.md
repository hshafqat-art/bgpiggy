# Future upstream split

No code is being upstreamed as part of this packaging change. A later cleanup
can use the following ownership boundary. The comparison against current
ASAPQuery `main` and the path-by-path migration plan are in
[`UPSTREAM_COMPARISON.md`](UPSTREAM_COMPARISON.md). The source audit is in
[`UPSTREAM_FUNCTION_COMPARISON.md`](UPSTREAM_FUNCTION_COMPARISON.md), with an
exhaustive path list in [`UPSTREAM_FILE_STATUS.md`](UPSTREAM_FILE_STATUS.md).

## Generic ASAPQuery code

These concepts are not BGP-specific and are candidates for contribution to
ASAPQuery:

- workload parsing and query decomposition interfaces;
- logical requirements and residual query plans;
- exact and approximate maintained-state interfaces;
- workload-wide candidate selection and cost modeling;
- time-window composition, state storage, and query serving;
- backend routing and partial-fallback interfaces.

The goal of a future upstream change should be a small, tested interface or
operator at a time, not a bulk copy of the BGP branch.

## BGPronto code

These pieces should remain in the BGP-facing package or in a separately owned
BGP extension crate:

- MRT decoding and collector metadata handling;
- BGP field mappings;
- origin-AS, path-length, AS-member, and AS-edge derivations;
- route-change and inter-arrival derivations;
- BGP-specific SQL recognition and validation;
- BGP example workloads and operator-facing defaults.

## Experiment-only code

The following should not be part of a production package or an ASAPQuery
library API:

- paper workload launchers and result collectors;
- machine-specific paths and server setup;
- baseline-specific ClickHouse schemas;
- plotting and paper figure scripts;
- synthetic scaling controls and one-off audit tools.

Before upstreaming, each proposed generic component should have a narrow API,
unit tests independent of BGP, and a clear caller in both ASAPQuery and
BGPronto.

