#!/usr/bin/env python3
"""Build the fixed 12-shape main BGP workload suite.

Each base workload contains twelve semantic query shapes. A separate expansion
step binds every shape to four active resource profiles, yielding the locked
48-panel dashboard used by the recurring evaluation.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import yaml


# Same cadence/range layout as the validated W4 dashboard: two one-minute,
# nine five-minute, and one fifteen-minute shape. Four profiles yield 5,568
# executions per dashboard over six hours; four copies yield 22,272.
SLOTS = (
    {"range_ms": 3_600_000, "cadence_ms": 60_000, "latency_slo_ms": 500},
    {"range_ms": 21_600_000, "cadence_ms": 300_000, "latency_slo_ms": 750},
    {"range_ms": 3_600_000, "cadence_ms": 300_000, "latency_slo_ms": 750},
    {"range_ms": 3_600_000, "cadence_ms": 300_000, "latency_slo_ms": 750},
    {"range_ms": 21_600_000, "cadence_ms": 900_000, "latency_slo_ms": 1_000},
    {"range_ms": 3_600_000, "cadence_ms": 300_000, "latency_slo_ms": 1_000},
    {"range_ms": 21_600_000, "cadence_ms": 300_000, "latency_slo_ms": 1_000},
    {"range_ms": 3_600_000, "cadence_ms": 300_000, "latency_slo_ms": 1_000},
    {"range_ms": 3_600_000, "cadence_ms": 300_000, "latency_slo_ms": 750},
    {"range_ms": 3_600_000, "cadence_ms": 300_000, "latency_slo_ms": 1_000},
    {"range_ms": 3_600_000, "cadence_ms": 300_000, "latency_slo_ms": 1_000},
    {"range_ms": 3_600_000, "cadence_ms": 60_000, "latency_slo_ms": 500},
)


WORKLOADS = {
    "w1_core": {
        "source": "workloads/paper/sources/w1_authoritative_queries.json",
        "ids": (
            "q001", "q003", "q007", "q010", "q011", "q026",
            "q027", "q034", "q054", "q029", "q095", "q002",
        ),
        # Query-specific parameter semantics. Every query is instantiated once
        # per profile, but it consumes the parameter meaningful to that query.
        "scopes": {
            "q001": "prefix", "q003": "prefix", "q007": "peer_asn",
            "q010": "prefix", "q011": "prefix", "q026": "peer_asn",
            "q027": "prefix", "q034": "peer_asn", "q054": "prefix",
            "q029": "peer_asn", "q095": "peer_asn", "q002": "prefix",
        },
    },
    "w2_stateless": {
        "source": "workloads/paper/sources/w2_authoritative_queries.json",
        "ids": (
            "q009", "q017", "q019", "q033", "q035", "q045",
            "q047", "q068", "q096", "q101", "q115", "q174",
        ),
        # W2 evaluates stateless, per-update derivations.  Queries are bound to
        # the resource dimension that an operator would naturally select for
        # that panel instead of applying one arbitrary parameter everywhere.
        "scopes": {
            "q009": "peer_asn",
            "q017": "path_asn_parameter",
            "q019": "origin_asn_parameter",
            "q033": "peer_asn",
            "q035": "peer_asn",
            "q045": "peer_asn",
            "q047": "peer_asn",
            "q068": "prefix",
            "q096": "peer_asn",
            "q101": "prefix",
            "q115": "peer_asn",
            "q174": "prefix",
        },
    },
    "w3_stateful": {
        "source": "workloads/paper/sources/w3_authoritative_queries.json",
        "ids": (
            "q078", "q083", "q087", "q113", "q114", "q128",
            "q129", "q133", "q139", "q156", "q188", "q191",
        ),
        # W3 deliberately exercises maintained/composed state: nested
        # histograms, semi-joins, window functions, conditional ratios,
        # latest-value state, partitioned top-N, and cumulative totals.
        # Bind each shape to the operator parameter an actual dashboard would
        # expose; do not multiply every query by one arbitrary predicate.
        "scopes": {
            "q078": "peer_asn",
            "q083": "path_asn_parameter",
            "q087": "peer_asn",
            "q113": "peer_asn",
            "q114": "peer_asn",
            "q128": "peer_asn",
            "q129": "peer_asn_all_scans",
            "q133": "peer_asn",
            "q139": "prefix",
            "q156": "prefix",
            "q188": "peer_asn",
            "q191": "prefix",
        },
    },
    "w5_operational": {
        # Update-only panels that directly reproduce report shapes exposed by
        # Cloudflare Radar, Hurricane Electric, and Potaroo. Stateful route
        # availability, current MOAS, and route-table-diff panels are excluded:
        # those need an initial RIB or router-local telemetry, neither of which
        # is present in this six-hour RIS-update trace.
        "source": "workloads/paper/sources/w5_operational_queries.json",
        "ids": (
            "q501", "q502", "q503", "q504", "q505", "q506",
            "q507", "q508", "q509", "q510", "q511", "q512",
        ),
        "scopes": {
            # Four active peer profiles make four distinct operational
            # dashboards. Four dashboard copies are then replayed concurrently,
            # matching W1--W4 without manufacturing identical global panels.
            "q501": "peer_asn", "q502": "peer_asn",
            "q503": "peer_asn", "q504": "peer_asn",
            "q505": "peer_asn", "q506": "peer_asn",
            "q507": "peer_asn", "q508": "peer_asn",
            "q509": "peer_asn", "q510": "peer_asn",
            "q511": "peer_asn", "q512": "peer_asn",
        },
    },
}


W5_TITLES = {
    "q501": "Most-updated prefixes",
    "q502": "Prefixes with the most announcements",
    "q503": "Prefixes with the most withdrawals",
    "q504": "Origin ASes with the most announcements",
    "q505": "Origin ASes announcing the most distinct prefixes",
    "q506": "Origin ASes with the most announcements per prefix",
    "q507": "Prefix announcement and withdrawal activity",
    "q508": "Peer sessions sending the most announcements",
    "q509": "Peer sessions sending the most withdrawals",
    "q510": "Prefixes with the most announcement/withdrawal transitions",
    "q511": "AS-path length distribution",
    "q512": "Announcement and withdrawal activity over time",
}


W5_PROVENANCE = {
    "q501": [
        {
            "source": "Cloudflare Radar BGP API",
            "operation": "top prefixes by BGP updates",
            "url": "https://developers.cloudflare.com/api/resources/radar/subresources/bgp/subresources/top/methods/prefixes/",
        },
        {
            "source": "Potaroo BGP Instability Report",
            "operation": "50 most active prefixes",
            "url": "https://www.potaroo.net/bgpupds/reports/bgpupd.html",
        },
    ],
    "q502": [
        {
            "source": "Cloudflare Radar BGP API",
            "operation": "top prefixes filtered to announcements",
            "url": "https://developers.cloudflare.com/api/resources/radar/subresources/bgp/subresources/top/methods/prefixes/",
        },
        {
            "source": "Hurricane Electric BGP Toolkit",
            "operation": "announcement activity by prefix",
            "url": "https://bgp.he.net/report/netstats#_flap",
        },
    ],
    "q503": [
        {
            "source": "Cloudflare Radar BGP API",
            "operation": "top prefixes filtered to withdrawals",
            "url": "https://developers.cloudflare.com/api/resources/radar/subresources/bgp/subresources/top/methods/prefixes/",
        },
        {
            "source": "Hurricane Electric BGP Toolkit",
            "operation": "withdrawal activity by prefix",
            "url": "https://bgp.he.net/report/netstats#_flap",
        },
    ],
    "q504": [
        {
            "source": "Cloudflare Radar BGP API",
            "operation": "top ASes by BGP updates",
            "url": "https://developers.cloudflare.com/api/typescript/resources/radar/subresources/bgp/",
        },
        {
            "source": "Potaroo BGP Instability Report",
            "operation": "50 most active ASes",
            "url": "https://www.potaroo.net/bgpupds/reports/bgpupd.html",
        },
    ],
    "q505": [{
        "source": "Potaroo BGP Instability Report",
        "operation": "active-AS prefix counts",
        "url": "https://www.potaroo.net/bgpupds/reports/bgpupd.html",
    }],
    "q506": [{
        "source": "Potaroo BGP Instability Report",
        "operation": "AS ranking by updates per prefix",
        "url": "https://www.potaroo.net/bgpupds/reports/bgpupd.html",
    }],
    "q507": [{
        "source": "Hurricane Electric BGP Toolkit",
        "operation": "announcement and withdrawal activity by prefix",
        "url": "https://bgp.he.net/report/netstats#_flap",
    }],
    "q508": [{
        "source": "Hurricane Electric BGP Toolkit",
        "operation": "announcement activity by peer IP",
        "url": "https://bgp.he.net/report/netstats#_flap",
    }],
    "q509": [{
        "source": "Hurricane Electric BGP Toolkit",
        "operation": "withdrawal activity by peer IP and ASN",
        "url": "https://bgp.he.net/report/netstats#_flap",
    }],
    "q510": [{
        "source": "Hurricane Electric BGP Toolkit",
        "operation": "flapping prefixes",
        "url": "https://bgp.he.net/report/netstats#_flap",
    }],
    "q511": [{
        "source": "Hurricane Electric BGP Toolkit",
        "operation": "AS path lengths",
        "url": "https://bgp.he.net/report/netstats#_flap",
    }],
    "q512": [
        {
            "source": "Cloudflare Radar BGP API",
            "operation": "BGP update time series",
            "url": "https://developers.cloudflare.com/api/typescript/resources/radar/subresources/bgp/",
        },
        {
            "source": "Potaroo BGP Instability Report",
            "operation": "hourly update and withdrawal profiles",
            "url": "https://www.potaroo.net/bgpupds/reports/bgpupd.html",
        },
    ],
}


TOPK = {
    "q007": {"key_columns": [0], "score_column": 1},
    "q010": {"key_columns": [0], "score_column": 1},
    "q026": {"key_columns": [0], "score_column": 1},
    "q027": {"key_columns": [0, 1], "score_column": 2, "ip_columns": [0]},
    "q034": {"key_columns": [0], "score_column": 1},
    "q029": {"key_columns": [0], "score_column": 1},
    "q095": {"key_columns": [0], "score_column": 3},
    "q009": {"key_columns": [0], "score_column": 1},
    "q068": {"key_columns": [0], "score_column": 1},
    "q101": {"key_columns": [0], "score_column": 1},
    "q174": {"key_columns": [0], "score_column": 1},
    "q501": {"key_columns": [0], "score_column": 1},
    "q502": {"key_columns": [0], "score_column": 1},
    "q503": {"key_columns": [0], "score_column": 1},
    "q504": {"key_columns": [0], "score_column": 1},
    "q507": {"key_columns": [0], "score_column": 3},
    "q508": {"key_columns": [0, 1, 2], "score_column": 3, "ip_columns": [1]},
    "q509": {"key_columns": [0, 1, 2], "score_column": 3, "ip_columns": [1]},
    "q114": {
        "key_columns": [0],
        "score_column": 1,
        "order": "asc",
        # q114 uses a quantile sketch over integer-second inter-arrival gaps.
        # Near zero, a one-second sketch difference can exceed the generic 5%
        # relative-error gate despite preserving the selected peers and order.
        "maximum_absolute_score_error": 1.0,
    },
}
TIMESTAMP_COLUMNS = {
    "q003": [0], "q054": [1, 2], "q133": [0], "q139": [2],
    "q188": [0], "q512": [0],
}
IP_COLUMNS = {
    "q027": [0], "q054": [0],
    "q113": [0], "q114": [0], "q128": [0],
}

TITLES = {
    "q001": "Total updates for a monitored prefix (rolling 1 hour)",
    "q003": "Hourly update volume for a monitored prefix (rolling 6 hours)",
    "q007": "Top prefixes received from a monitored peer (rolling 1 hour)",
    "q010": "Top peer ASNs carrying a monitored prefix (rolling 1 hour)",
    "q011": "Distinct peers carrying a monitored prefix (rolling 6 hours)",
    "q026": "Highest-churn prefixes received from a monitored peer (rolling 1 hour)",
    "q027": "Peers withdrawing a monitored prefix (rolling 6 hours)",
    "q034": "MED distribution from a monitored peer (rolling 1 hour)",
    "q054": "First/last-seen peers for a monitored prefix (rolling 1 hour)",
    "q029": "Most common community sets from a monitored peer (rolling 1 hour)",
    "q095": "Prefix announcement/withdrawal churn from a monitored peer (rolling 1 hour)",
    "q002": "Announcement/withdrawal split for a monitored prefix (rolling 1 hour)",
    "q009": "Top derived origin ASNs from a monitored peer (rolling 1 hour)",
    "q017": "Updates whose derived AS path contains a monitored ASN (rolling 6 hours)",
    "q019": "Announcements with a monitored derived origin ASN (rolling 1 hour)",
    "q033": "Derived community-count distribution from a monitored peer (rolling 1 hour)",
    "q035": "Average MED by derived origin from a monitored peer (rolling 6 hours)",
    "q045": "Long IPv4 announcements from a monitored peer (rolling 1 hour)",
    "q047": "IPv6 prefix-length distribution from a monitored peer (rolling 6 hours)",
    "q068": "Derived first-hop ASNs for a monitored prefix (rolling 1 hour)",
    "q096": "Distinct derived origin ASNs from a monitored peer (rolling 1 hour)",
    "q101": "ASNs appearing in paths for a monitored prefix (rolling 1 hour)",
    "q115": "Derived origins and distinct prefixes from a monitored peer (rolling 1 hour)",
    "q174": "Derived first-two-hop paths for a monitored prefix (rolling 1 hour)",
    "q078": "Distribution of per-prefix update counts from a monitored peer (rolling 1 hour)",
    "q083": "Withdrawals for prefixes announced by a monitored origin ASN (rolling 6 hours)",
    "q087": "Announcement/withdrawal percentage for a monitored peer (rolling 1 hour)",
    "q113": "Withdrawal-only sessions for a monitored peer ASN (rolling 1 hour)",
    "q114": "Median inter-arrival gap by session for a monitored peer ASN (rolling 6 hours)",
    "q128": "Withdrawal-to-announcement ratio by session for a monitored peer ASN (rolling 1 hour)",
    "q129": "Communities used by top origins from a monitored peer ASN (rolling 6 hours)",
    "q133": "Weekly MOAS-prefix histogram from a monitored peer ASN (rolling 1 hour)",
    "q139": "Latest route operation for a monitored prefix (rolling 1 hour)",
    "q156": "Peer share for a monitored prefix (rolling 1 hour)",
    "q188": "Hourly top prefixes from a monitored peer ASN (rolling 1 hour)",
    "q191": "Cumulative peer contribution for a monitored prefix (rolling 1 hour)",
}

OPERATIONAL_USES = {
    "q001": "Prefix activity tile",
    "q003": "Prefix activity time series",
    "q007": "Peer route-volume ranking",
    "q010": "Neighbor visibility for a prefix",
    "q011": "Prefix visibility across peers",
    "q026": "Peer-scoped flap detection",
    "q027": "Withdrawal-source diagnosis",
    "q034": "Neighbor policy/MED diagnosis",
    "q054": "Peer visibility change detection",
    "q029": "BGP community usage monitoring",
    "q095": "Peer-scoped prefix churn diagnosis",
    "q002": "Announcement-versus-withdrawal tile",
    "q009": "Neighbor origin ranking",
    "q017": "AS-path presence monitoring",
    "q019": "Origin-specific announcement counter",
    "q033": "Community-complexity distribution",
    "q035": "MED policy by derived origin",
    "q045": "Long-prefix filtering monitor",
    "q047": "IPv6 prefix-length distribution",
    "q068": "First-hop path diagnosis",
    "q096": "Origin diversity tile",
    "q101": "AS-path membership ranking",
    "q115": "Origin and prefix diversity ranking",
    "q174": "Ingress path-pair ranking",
    "q078": "Route-churn distribution",
    "q083": "Origin-conditioned withdrawal diagnosis",
    "q087": "Peer operation-mix percentage",
    "q113": "Withdrawal-only session detection",
    "q114": "Session timing/anomaly monitoring",
    "q128": "Session withdrawal-risk ranking",
    "q129": "Origin/community correlation",
    "q133": "MOAS activity tracking",
    "q139": "Latest route-state snapshot",
    "q156": "Prefix visibility share by peer",
    "q188": "Per-hour churn ranking",
    "q191": "Cumulative peer contribution",
    "q501": "Update-volume prefix leaderboard",
    "q502": "Announcement-volume prefix leaderboard",
    "q503": "Withdrawal-volume prefix leaderboard",
    "q504": "Origin-AS announcement leaderboard",
    "q505": "Origin-AS prefix-diversity leaderboard",
    "q506": "Updates-per-prefix AS leaderboard",
    "q507": "Combined prefix-activity leaderboard",
    "q508": "Announcement-heavy peer-session leaderboard",
    "q509": "Withdrawal-heavy peer-session leaderboard",
    "q510": "Announcement/withdrawal flap leaderboard",
    "q511": "AS-path length histogram",
    "q512": "Update-volume time series",
}


def title_catalog(root: Path) -> dict[str, str]:
    titles: dict[str, str] = {}
    for path in (root / "local_experiments/eval_workloads").glob("W_*.yaml"):
        for query in yaml.safe_load(path.read_text()).get("queries", []):
            titles.setdefault(query["id"], query.get("title", query["id"]))
    return titles


def comparison(query_id: str) -> tuple[str, dict]:
    accuracy = "exact"
    if query_id in TOPK:
        accuracy = "approx_topk"
        config: dict = {"kind": "topk", **TOPK[query_id]}
    else:
        config = {"kind": "exact"}
    if query_id == "q054":
        # ORDER BY total_updates DESC LIMIT 30 has no deterministic key
        # tiebreaker. Values above the cutoff and all shared-row payloads must
        # remain exact; keys tied at the cutoff may differ.
        config = {"kind": "exact_topk", "key_columns": [0], "score_column": 3}
    if query_id in {"q035", "q115"}:
        # These are exact aggregates with an ORDER BY/LIMIT cutoff.  Different
        # keys tied at the cutoff are semantically interchangeable, while all
        # shared payload columns must remain exact.
        config = {"kind": "exact_topk", "key_columns": [0], "score_column": 1}
    if query_id == "q505":
        config = {"kind": "exact_topk", "key_columns": [0], "score_column": 1}
    if query_id == "q506":
        config = {"kind": "exact_topk", "key_columns": [0], "score_column": 3}
    if query_id == "q510":
        config = {"kind": "exact_topk", "key_columns": [0], "score_column": 1}
    if query_id in {"q087", "q113", "q156"}:
        # q087 has no LIMIT, but this form also gives its rounded percentage
        # payload numeric comparison instead of brittle string formatting.
        config = {"kind": "exact_topk", "key_columns": [0], "score_column": 1}
    if query_id == "q128":
        config = {"kind": "exact_topk", "key_columns": [0], "score_column": 3}
    if query_id == "q139":
        config = {"kind": "arg_extremum"}
    if query_id == "q188":
        # The SQL computes an independent top five inside each hour and ranks
        # by count only. Prefixes tied at an hourly cutoff are interchangeable,
        # while every selected count must remain exact.
        config = {
            "kind": "exact_topk",
            "partition_columns": [0],
            "key_columns": [1],
            "score_column": 2,
            # row_number() orders by count only. Equal-count rows may receive
            # either rank without changing the SQL result's semantics.
            "ignore_columns": [3],
        }
    if query_id == "q191":
        # ORDER BY cnt DESC LIMIT 40 has no peer-AS tie-breaker. Peers tied
        # at the cutoff are interchangeable; every shared peer's exact count
        # and cumulative running-total payload must still match.
        config = {"kind": "exact_topk", "key_columns": [0], "score_column": 1}
    if query_id in TIMESTAMP_COLUMNS:
        config["timestamp_columns"] = TIMESTAMP_COLUMNS[query_id]
    if query_id == "q003":
        config["drop_zero_score_rows"] = True
        config["zero_score_column"] = 1
    if query_id == "q512":
        # ClickHouse returns a sparse GROUP BY time series, while maintained
        # dashboard state emits explicit empty minute buckets.  A bucket is
        # presentation-only only when both measures are zero.
        config["drop_zero_score_rows"] = True
        config["zero_score_columns"] = [1, 2]
    if query_id in IP_COLUMNS:
        config["ip_columns"] = IP_COLUMNS[query_id]
    return accuracy, config


def build(root: Path, name: str, specification: dict, titles: dict[str, str]) -> dict:
    source_paths = specification.get("sources", (specification.get("source"),))
    catalog = {}
    source_by_query = {}
    for source_name in source_paths:
        if source_name is None:
            continue
        source = root / source_name
        if not source.is_file():
            # On Neptune, evaluation scripts are deployed under
            # $EVAL_ROOT/evaluation while --repo-root is $EVAL_ROOT/repo.
            # Keep authoritative workload sources repo-relative, but allow a
            # W5 source shipped beside this builder to resolve in either
            # layout.
            adjacent = Path(__file__).with_name(Path(source_name).name)
            if adjacent.is_file():
                source = adjacent
        for query in json.loads(source.read_text()):
            query_id = query["id"]
            if query_id in catalog:
                raise ValueError(f"duplicate query ID {query_id} across workload sources")
            catalog[query_id] = query
            source_by_query[query_id] = source_name
    selected = [catalog[query_id] for query_id in specification["ids"]]
    queries = []
    for slot_number, (source_query, slot) in enumerate(zip(selected, SLOTS), start=1):
        query_id = source_query["id"]
        accuracy, comparison_config = comparison(query_id)
        scope = specification["scopes"][query_id]
        sql = source_query["sql"]
        if scope == "path_asn_parameter":
            fixed_asn = {"q017": "174", "q083": "7018"}.get(query_id)
            if fixed_asn is None or fixed_asn not in sql:
                raise ValueError(f"{query_id}: expected fixed path ASN")
            sql = sql.replace(fixed_asn, "__RESOURCE_ASN__")
        elif scope == "origin_asn_parameter":
            if "13335" not in sql:
                raise ValueError(f"{query_id}: expected fixed origin ASN 13335")
            sql = sql.replace("13335", "__RESOURCE_ASN__")
        if query_id == "q114":
            # The source query intentionally reads one preceding event for
            # lagInFrame, producing three timestamp bounds. The recurring
            # evaluator moves complete bound pairs. For the fixed rolling
            # dashboard contract, restrict both the stateful input and outer
            # result to the same requested window so both systems receive four
            # movable bounds and exactly the same event population.
            inner_end = "AND timestamp < '2024-01-08 00:00:00'"
            if inner_end not in sql:
                raise ValueError("q114: expected inner timestamp upper bound")
            sql = sql.replace(
                inner_end,
                "AND timestamp >= '2024-01-07 00:00:00' " + inner_end,
                1,
            )
        if query_id == "q133":
            # The authoritative text aliases the inner weekly bucket back to
            # `timestamp`. ClickHouse expands that alias in WHERE and then
            # compares a Date bucket with DateTime literals. Preserve the
            # query's meaning with the non-shadowing spelling already used by
            # the validated W3 supported subset.
            old_prefix = (
                "SELECT toStartOfWeek(timestamp) AS week_start, "
                "count(*) AS moas_prefix_count FROM (   "
                "SELECT toStartOfWeek(timestamp) AS timestamp,"
            )
            new_prefix = (
                "SELECT week_start, count(*) AS moas_prefix_count FROM (   "
                "SELECT toStartOfWeek(timestamp) AS week_start,"
            )
            if old_prefix not in sql or "GROUP BY timestamp, prefix" not in sql:
                raise ValueError("q133: expected shadowing weekly-bucket query")
            sql = sql.replace(old_prefix, new_prefix, 1)
            sql = sql.replace("GROUP BY timestamp, prefix", "GROUP BY week_start, prefix", 1)
        query = {
            "id": query_id,
            "title": W5_TITLES[query_id] if name == "w5_operational" else TITLES[query_id],
            "class": name,
            "workload_class": name,
            "operational_use": OPERATIONAL_USES[query_id],
            "profile_scope": scope,
            "slot": slot_number,
            **slot,
            "accuracy": accuracy,
            "retention_ms": slot["range_ms"] + max(slot["cadence_ms"], 300_000),
            "max_panes_per_query": 32,
            "comparison": comparison_config,
            "source_query": f"{source_by_query[query_id]}#{query_id}",
            "sql": sql,
        }
        if name == "w5_operational":
            query["operational_sources"] = W5_PROVENANCE[query_id]
        queries.append(query)
    return {
        "name": f"bgp_main_{name}_v1",
        "version": 1,
        "collector": "rrc00",
        "trace": {
            "source": "RIPE RIS updates",
            "start": "2024-01-02 00:00:00",
            "publish_interval_ms": 300_000,
            "warmup_hours": 0,
            "measurement_hours": 6,
        },
        "supported_rollups_ms": [60_000, 300_000, 900_000, 3_600_000, 21_600_000, 86_400_000],
        "evaluation": {
            "continuous_ingest": True,
            "execute_at_declared_cadence": True,
            "dashboard_copies": 4,
            "resource_profiles": 4,
            "max_panes_per_query": 32,
        },
        "queries": queries,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[3])
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    titles = title_catalog(args.repo_root)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    manifest = {"version": 1, "shape_count": 12, "profile_count": 4, "workloads": {}}
    for name, specification in WORKLOADS.items():
        workload = build(args.repo_root, name, specification, titles)
        output = args.output_dir / f"{name}_12shapes.yaml"
        output.write_text(yaml.safe_dump(workload, sort_keys=False, width=110))
        manifest["workloads"][name] = {
            "path": str(output),
            "query_ids": [query["id"] for query in workload["queries"]],
        }
    (args.output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
