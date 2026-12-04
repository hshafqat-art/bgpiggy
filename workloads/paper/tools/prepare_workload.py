#!/usr/bin/env python3
"""Validate the recurring BGP workload and freeze planner/replay inputs."""

from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

BOUND = re.compile(r"timestamp\s*(>=|>|<=|<)\s*'[^']+'", re.IGNORECASE)
TABLE = {
    "name": "bgp",
    "time_column": "timestamp",
    "value_columns": ["__event_count__"],
    "metadata_columns": [
        "collector", "operation", "prefix", "peer_ip", "peer_asn", "as_path",
        "origin", "next_hop", "local_pref", "med", "communities", "atomic",
        "aggr_asn", "aggr_ip", "source_file",
    ],
}


def timestamp(value: datetime) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S")


def bind_range(sql: str, start: datetime, end: datetime) -> str:
    """Move every explicit population in a query to the same rolling range."""
    matches = list(BOUND.finditer(sql))
    if not matches or len(matches) % 2:
        raise ValueError(f"expected timestamp bound pairs, found {len(matches)}")
    pieces, cursor = [], 0
    for match in matches:
        operator = match.group(1)
        value = start if operator.startswith(">") else end
        pieces.extend((sql[cursor:match.start()], f"timestamp {operator} '{timestamp(value)}'"))
        cursor = match.end()
    pieces.append(sql[cursor:])
    return "".join(pieces).rstrip().rstrip(";")


def shared_hierarchy(queries: list[dict], supported: list[int], ingestion_ms: int,
                     max_rollup_fan_in: int = 12) -> list[int]:
    base = max(1, ingestion_ms)
    candidates = sorted({base, *(x for x in supported if x >= base and x % base == 0)})
    selected = [base]
    for target in candidates[1:]:
        if not any(q["range_ms"] >= target and q["range_ms"] % target == 0 for q in queries):
            continue
        previous = selected[-1]
        if target // previous > max_rollup_fan_in:
            bridges = [x for x in candidates if previous < x < target
                       and x % previous == 0 and target % x == 0
                       and x // previous <= max_rollup_fan_in]
            if bridges and selected[-1] != bridges[-1]:
                selected.append(bridges[-1])
        previous = selected[-1]
        if target % previous == 0 and target // previous <= max_rollup_fan_in:
            selected.append(target)
    return selected


def temporal_plan(query: dict, supported: list[int], ingestion_ms: int) -> dict:
    boundary = max(ingestion_ms, query["cadence_ms"], 1)
    candidates = sorted({level for level in supported
                         if boundary < level <= query["range_ms"]
                         and level % boundary == 0})

    def worst_case(levels: list[int]) -> int:
        worst = 0
        for start in range(0, levels[-1], boundary):
            end = start + query["range_ms"]
            cursor = start
            panes = 0
            while cursor < end:
                usable = [level for level in levels
                          if cursor % level == 0 and cursor + level <= end]
                if not usable:
                    return 2**31 - 1
                cursor += max(usable)
                panes += 1
            worst = max(worst, panes)
        return worst

    best = None
    for size in range(len(candidates) + 1):
        for subset in itertools.combinations(candidates, size):
            levels = [boundary, *subset]
            panes = worst_case(levels)
            if panes <= query["max_panes_per_query"]:
                candidate = (len(levels), panes, levels)
                if best is None or candidate < best:
                    best = candidate
    if best is None:
        levels = [boundary, *candidates]
        panes = worst_case(levels)
    else:
        _, panes, levels = best
    return {
        "query_id": query["id"], "range_ms": query["range_ms"],
        "cadence_ms": query["cadence_ms"], "levels_ms": levels,
        "retention_ms": query["retention_ms"],
        "estimated_worst_case_panes": panes,
        "max_panes_per_query": query["max_panes_per_query"],
        "feasible": panes <= query["max_panes_per_query"],
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workload", type=Path, default=Path(__file__).with_name("workload.yaml"))
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--ingestion-interval-ms", type=int, default=60_000)
    parser.add_argument(
        "--cms-topk-min-width",
        type=int,
        choices=(256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536),
        default=65_536,
        help=(
            "minimum CMS width available to direct top-k queries; the default "
            "preserves the frozen evaluation configuration"
        ),
    )
    parser.add_argument(
        "--cms-topk-min-depth",
        type=int,
        choices=(3, 5),
        default=5,
        help=(
            "minimum CMS depth available to direct top-k queries; the default "
            "preserves the frozen evaluation configuration"
        ),
    )
    parser.add_argument(
        "--cms-topk-heap-multiplier",
        type=int,
        choices=range(1, 33),
        default=4,
        help=(
            "candidate-heap capacity as a multiple of the SQL LIMIT; the "
            "default preserves the frozen evaluation configuration"
        ),
    )
    args = parser.parse_args()

    workload = yaml.safe_load(args.workload.read_text())
    queries = workload["queries"]
    publish_interval_ms = int(workload["trace"]["publish_interval_ms"])
    ids = [query["id"] for query in queries]
    if len(ids) != len(set(ids)):
        raise SystemExit("duplicate query IDs")
    for query in queries:
        # A rolling query needs its range plus the larger of one refresh or
        # one source-publication interval, so accelerated five-minute file
        # replay cannot reclaim state needed by intervening one-minute reads.
        # Keeping two days for one- and six-hour panels defeats bounded-state
        # evaluation and is not the deployed policy.
        required_retention = query["range_ms"] + max(
            query["cadence_ms"], publish_interval_ms
        )
        if query.get("retention_ms") != required_retention:
            raise SystemExit(
                f"{query['id']} retention_ms must be range_ms plus the larger "
                f"of cadence_ms and source publish_interval_ms "
                f"({required_retention}), got {query.get('retention_ms')}"
            )

    hierarchy = shared_hierarchy(
        queries, workload["supported_rollups_ms"], args.ingestion_interval_ms
    )
    plans = [temporal_plan(q, hierarchy, args.ingestion_interval_ms) for q in queries]
    infeasible = [p["query_id"] for p in plans if not p["feasible"]]
    if infeasible:
        raise SystemExit(f"pane budget exceeded: {' '.join(infeasible)}")

    trace_start = datetime.fromisoformat(workload["trace"]["start"]).replace(tzinfo=timezone.utc)
    measure_start = trace_start + timedelta(hours=workload["trace"]["warmup_hours"])
    measure_end = measure_start + timedelta(hours=workload["trace"]["measurement_hours"])

    planner_groups, schedule = [], []
    for query in queries:
        qid = int(query["id"][1:])
        first_end = measure_start
        first_sql = bind_range(
            query["sql"], first_end - timedelta(milliseconds=query["range_ms"]), first_end
        )
        planner_groups.append({
            "id": qid, "repetition_delay_ms": query["cadence_ms"],
            # Dashboard panels are optimizer-placed by default. Workloads may
            # still force `maintained` or `backend` for controlled ablations.
            "execution": query.get("execution", "auto"),
            "controller_options": {
                "accuracy_sla": 1.0 if query["accuracy"].startswith("exact") else 0.99,
                "latency_sla": float(query["latency_slo_ms"]),
            },
            "queries": [first_sql],
        })
        at = measure_start
        while at < measure_end:
            scheduled_query = {
                "query_id": query["id"], "scheduled_at": at.isoformat(),
                "deadline_ms": query["latency_slo_ms"], "accuracy": query["accuracy"],
                "execution": query.get("execution", "auto"),
                "sql": bind_range(query["sql"], at - timedelta(milliseconds=query["range_ms"]), at),
            }
            for metadata_key in (
                "base_query_id",
                "resource_id",
                "resource_asn",
                "resource_prefix",
                "resource_peer_asn",
                "resource_peer_ip",
                "profile_scope",
                "comparison",
                "workload_class",
            ):
                if metadata_key in query:
                    scheduled_query[metadata_key] = query[metadata_key]
            if "arg_extremum_tie_policy" in query:
                scheduled_query["arg_extremum_tie_policy"] = query[
                    "arg_extremum_tie_policy"
                ]
            schedule.append(scheduled_query)
            at += timedelta(milliseconds=query["cadence_ms"])

    args.output_dir.mkdir(parents=True, exist_ok=True)
    planner = {
        "tables": [TABLE], "query_groups": planner_groups,
        "sketch_parameters": {
            "CountMinSketch": {"depth": 5, "width": 4096},
            # The dashboard acceptance gate requires >=90% top-k overlap and
            # <=5% mean relative error. A 4096-wide sketch missed that gate
            # for q007 on the frozen trace (85% / 6.7%). Direct rankings use
            # the 65536-wide floor that passes the W5 q501/q502 gate. A
            # composite heap only generates candidates whose payload scores
            # are recomputed from exact sibling states; SQL lowering safely
            # specializes that internal role to the separately validated
            # 16384-wide table.
            "CountMinSketchWithHeap": {
                "depth": args.cms_topk_min_depth,
                "width": args.cms_topk_min_width,
                "heap_multiplier": args.cms_topk_heap_multiplier,
            },
            "HLL": {"precision": 14},
        },
        # A live dashboard has an event-time retention contract. Circular
        # retention bounds warm-up panes that were never queried; read-based
        # cleanup cannot reclaim those panes and grows with trace duration.
        "aggregate_cleanup": {"policy": "circular_buffer"},
    }
    (args.output_dir / "planner_input.yaml").write_text(yaml.safe_dump(planner, sort_keys=False, width=110))
    (args.output_dir / "temporal_plans.json").write_text(json.dumps(plans, indent=2) + "\n")
    (args.output_dir / "replay_schedule.jsonl").write_text(
        "".join(json.dumps(item, sort_keys=True) + "\n" for item in schedule)
    )
    manifest = {
        "workload": workload["name"], "version": workload["version"],
        "query_count": len(queries), "scheduled_execution_count": len(schedule),
        "maintained_query_ids": [
            query["id"] for query in queries
            if query.get("execution", "auto") == "maintained"
        ],
        "backend_query_ids": [
            query["id"] for query in queries
            if query.get("execution", "auto") == "backend"
        ],
        "auto_query_ids": [
            query["id"] for query in queries
            if query.get("execution", "auto") == "auto"
        ],
        "selected_shared_hierarchy_ms": hierarchy,
        "measurement_start": measure_start.isoformat(), "measurement_end": measure_end.isoformat(),
    }
    for name in ("planner_input.yaml", "temporal_plans.json", "replay_schedule.jsonl"):
        manifest[f"sha256_{name}"] = hashlib.sha256((args.output_dir / name).read_bytes()).hexdigest()
    (args.output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
