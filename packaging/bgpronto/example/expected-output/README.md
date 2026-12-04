# Expected example output

A successful `run.sh example` creates:

```text
bgpronto-example-run/
  data/
    updates.20100227.1600.gz
  plan/
    streaming_config.yaml
    inference_config.yaml
    logical_plan.json
    backend_routes.json
  output/
    engine.yaml
    query_engine.log
    console.log
  results/
    01_top_prefixes.tsv
    02_top_peers.tsv
    03_update_types.tsv
```

Each result file must be non-empty and match the corresponding checked-in TSV
file in this directory. The first column is the requested prefix, peer ASN, or
update type, and the second column is its count. The wrapper treats an HTTP
error, an ingestion timeout, a missing planner artifact, an empty response, or
a result mismatch as an example failure.

The expected rows are deterministic for the pinned fixture and were produced
by running the real planner and query engine end to end.

