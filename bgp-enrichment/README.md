# `bgp_enrichment`

Reusable BGP-specific operators shared by planning and execution code. The crate is intentionally independent of the query engine and storage layer.

It provides stateless derivations (`origin_asn`, path tokens/edges, path length, and time buckets) and small stateful operators (`PathChangeDetector` and `InterArrivalGap`). Applications can import it with `bgp_enrichment` and compose the results into their own summaries.

Sharing is semantic: two queries may reuse an enrichment result only when they use the same source fields, normalization, filters, partitioning, and parameters. A shared enrichment result is not itself a query result. Each query still needs a compatible maintained summary; the engine deduplicates those summaries by their aggregation configuration and key.
