#!/usr/bin/env python3
"""Select deterministic active ASN/prefix pairs from a frozen MRT trace."""

from __future__ import annotations

import argparse
import collections
import json
import re
import subprocess
from pathlib import Path

ASN = re.compile(r"^[0-9]+$")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--max-files", type=int, default=8)
    parser.add_argument("--count", type=int, default=64)
    args = parser.parse_args()

    files = sorted(args.input_dir.glob("*.gz"))[: args.max_files]
    if len(files) != args.max_files:
        raise SystemExit(f"expected {args.max_files} MRT files, found {len(files)}")

    asn_events: collections.Counter[str] = collections.Counter()
    pair_announcements: collections.Counter[tuple[str, str]] = collections.Counter()
    prefix_events: collections.Counter[str] = collections.Counter()
    prefix_withdrawals: collections.Counter[str] = collections.Counter()
    peer_events: collections.Counter[tuple[str, str]] = collections.Counter()

    for number, path in enumerate(files, start=1):
        process = subprocess.Popen(
            ["bgpdump", "-m", str(path)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        assert process.stdout is not None
        for line in process.stdout:
            parts = line.rstrip("\n").split("|")
            if len(parts) < 6 or parts[0] != "BGP4MP":
                continue
            operation, prefix = parts[2], parts[5]
            peer_ip, peer_asn = parts[3].strip(), parts[4].strip()
            if ASN.fullmatch(peer_asn) and peer_asn != "0" and peer_ip:
                peer_events[(peer_asn, peer_ip)] += 1
            prefix_events[prefix] += 1
            if operation == "W":
                prefix_withdrawals[prefix] += 1
                continue
            if operation != "A" or len(parts) < 7:
                continue
            final_asn = parts[6].strip().split(" ")[-1]
            if not ASN.fullmatch(final_asn) or final_asn == "0":
                continue
            asn_events[final_asn] += 1
            pair_announcements[(final_asn, prefix)] += 1
        stderr = process.stderr.read() if process.stderr is not None else ""
        status = process.wait()
        if status:
            raise SystemExit(f"bgpdump failed for {path.name}: {stderr[-500:]}")
        print(f"scanned {number}/{len(files)} {path.name}", flush=True)

    best_by_asn: dict[str, tuple[str, int]] = {}
    for (asn, prefix), count in pair_announcements.items():
        current = best_by_asn.get(asn)
        candidate = (prefix, count)
        if current is None or (count, prefix) > (current[1], current[0]):
            best_by_asn[asn] = candidate

    chosen = []
    used_prefixes: set[str] = set()
    ranked_asns = sorted(asn_events, key=lambda asn: (-asn_events[asn], int(asn)))
    for asn in ranked_asns:
        prefix, announcements = best_by_asn[asn]
        if prefix in used_prefixes:
            continue
        used_prefixes.add(prefix)
        chosen.append({
            "resource_id": f"resource_{len(chosen) + 1:03d}",
            "asn": int(asn),
            "prefix": prefix,
            "asn_announcements": asn_events[asn],
            "pair_announcements": announcements,
            "prefix_events": prefix_events[prefix],
            "prefix_withdrawals": prefix_withdrawals[prefix],
        })
        if len(chosen) == args.count:
            break
    if len(chosen) != args.count:
        raise SystemExit(f"needed {args.count} distinct active resources, found {len(chosen)}")

    # Several collector sessions may expose different peer IPs for the same
    # peer ASN.  Peer-scoped workload SQL filters by peer_asn, so selecting two
    # such sessions would generate duplicate queries.  Keep the busiest peer
    # IP for each ASN, then rank distinct ASNs.
    best_peer_by_asn: dict[str, tuple[str, int]] = {}
    for (peer_asn, peer_ip), count in peer_events.items():
        current = best_peer_by_asn.get(peer_asn)
        if current is None or (count, peer_ip) > (current[1], current[0]):
            best_peer_by_asn[peer_asn] = (peer_ip, count)
    ranked_peers = sorted(
        (
            (peer_asn, peer_ip, count)
            for peer_asn, (peer_ip, count) in best_peer_by_asn.items()
        ),
        key=lambda peer: (-peer[2], int(peer[0]), peer[1]),
    )
    if len(ranked_peers) < args.count:
        raise SystemExit(f"needed {args.count} active peers, found {len(ranked_peers)}")
    for resource, (peer_asn, peer_ip, count) in zip(chosen, ranked_peers):
        resource["peer_asn"] = int(peer_asn)
        resource["peer_ip"] = peer_ip
        resource["peer_events"] = count

    payload = {
        "selection": "distinct_active_origin_prefix_and_peer_asn_profiles",
        "input_files": [path.name for path in files],
        "resources": chosen,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps({"output": str(args.output), "resources": len(chosen)}, indent=2))


if __name__ == "__main__":
    main()
