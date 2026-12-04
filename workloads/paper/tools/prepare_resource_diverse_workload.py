#!/usr/bin/env python3
"""Expand one dashboard into dashboards for different active resources."""

from __future__ import annotations

import argparse
import copy
import json
import re
from pathlib import Path

import yaml

PREFIX_SCOPED = {"q001", "q003", "q009", "q022", "q026", "q063", "q139"}
ORIGIN_SCOPED = {"q007", "q013", "q039"}
FIXED_ASN = {"q018", "q121"}


def resolved_scope(query: dict) -> str:
    if query.get("profile_scope"):
        return query["profile_scope"]
    query_id = query["id"]
    if query_id in PREFIX_SCOPED:
        return "prefix"
    if query_id in ORIGIN_SCOPED or query_id in FIXED_ASN:
        return "origin_asn"
    raise ValueError(f"no resource scoping rule for {query_id}")


def add_predicate(sql: str, predicate: str) -> str:
    pattern = re.compile(r"(WHERE\s+collector\s*=\s*'rrc00')", re.IGNORECASE)
    if not pattern.search(sql):
        raise ValueError("collector predicate not found")
    return pattern.sub(rf"\1\n  AND {predicate}", sql, count=1)


def add_predicate_to_all_scans(sql: str, predicate: str) -> str:
    """Apply one resource predicate to every scan in a composite query."""
    pattern = re.compile(r"(WHERE\s+collector\s*=\s*'rrc00')", re.IGNORECASE)
    matches = list(pattern.finditer(sql))
    if not matches:
        raise ValueError("collector predicate not found")
    return pattern.sub(rf"\1\n  AND {predicate}", sql)


def scope_sql(query: dict, resource: dict) -> str:
    query_id = query["id"]
    sql = query["sql"]
    asn = resource["asn"]
    prefix = resource["prefix"]
    scope = resolved_scope(query)
    if scope == "prefix":
        return add_predicate(sql, f"prefix = '{prefix}'")
    if scope == "origin_asn":
        return add_predicate(sql, f"match(as_path, '(^| ){asn}$')")
    if scope == "peer_asn":
        return add_predicate(sql, f"peer_asn = '{resource['peer_asn']}'")
    if scope == "peer_asn_all_scans":
        return add_predicate_to_all_scans(
            sql, f"peer_asn = '{resource['peer_asn']}'"
        )
    if scope == "peer_ip":
        return add_predicate(sql, f"peer_ip = '{resource['peer_ip']}'")
    if scope == "path_asn_parameter":
        marker = "__RESOURCE_ASN__"
        if marker not in sql:
            raise ValueError(f"{query_id}: path-ASN parameter marker not found")
        return sql.replace(marker, str(asn))
    if scope == "origin_asn_parameter":
        marker = "__RESOURCE_ASN__"
        if marker not in sql:
            raise ValueError(f"{query_id}: origin-ASN parameter marker not found")
        return sql.replace(marker, str(asn))

    if query_id in PREFIX_SCOPED:
        return add_predicate(sql, f"prefix = '{prefix}'")
    if query_id in ORIGIN_SCOPED:
        needle = "WHERE collector = 'rrc00'\n"
        if needle not in sql:
            raise ValueError(f"{query_id}: collector predicate not found")
        predicate = f"  AND match(as_path, '(^| ){asn}$')\n"
        if query_id == "q007":
            predicate = "  AND operation = 'A'\n" + predicate
        return sql.replace(needle, needle + predicate, 1)
    if query_id in FIXED_ASN:
        if "15169" not in sql:
            raise ValueError(f"{query_id}: fixed ASN marker not found")
        return sql.replace("15169", str(asn))
    raise ValueError(f"no resource scoping rule for {query_id}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workload", required=True, type=Path)
    parser.add_argument("--resources", required=True, type=Path)
    parser.add_argument("--count", required=True, type=int)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    workload = yaml.safe_load(args.workload.read_text())
    resources = json.loads(args.resources.read_text())["resources"][: args.count]
    if len(resources) != args.count:
        raise SystemExit(f"requested {args.count} resources, found {len(resources)}")

    expanded = []
    for resource_index, resource in enumerate(resources, start=1):
        for base in workload["queries"]:
            query = copy.deepcopy(base)
            base_id = base["id"]
            base_number = int(base_id[1:])
            query["id"] = f"q{resource_index * 1000 + base_number}"
            query["base_query_id"] = base_id
            query["profile_scope"] = resolved_scope(base)
            query["resource_id"] = resource["resource_id"]
            query["resource_asn"] = resource["asn"]
            query["resource_prefix"] = resource["prefix"]
            query["resource_peer_asn"] = resource.get("peer_asn")
            query["resource_peer_ip"] = resource.get("peer_ip")
            query["title"] = (
                f"{base['title']} [{resource['resource_id']}: "
                f"AS{resource['asn']} {resource['prefix']}]"
            )
            query["sql"] = scope_sql(base, resource)
            expanded.append(query)

    workload["name"] = "bgp_resource_diverse_dashboard_v1"
    workload["resource_profiles"] = resources
    workload["queries"] = expanded
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(yaml.safe_dump(workload, sort_keys=False, width=110))
    print(json.dumps({
        "output": str(args.output),
        "resource_profiles": len(resources),
        "query_count": len(expanded),
    }, indent=2))


if __name__ == "__main__":
    main()
