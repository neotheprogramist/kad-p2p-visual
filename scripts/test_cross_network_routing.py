#!/usr/bin/env python3
"""Test cross-network routing in large NAT topology.

Sends messages between distant peers to test multi-hop AODV routing.
"""

import json
import re
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import Request, urlopen


def http_request(port: int, path: str, method: str = "GET", data: dict | None = None):
    """Make an HTTP request to a peer."""
    try:
        req = Request(f"http://localhost:{port}{path}", method=method)
        if data:
            req.add_header("Content-Type", "application/json")
            req.data = json.dumps(data).encode()
        with urlopen(req, timeout=10) as r:
            body = r.read()
            return json.loads(body) if body else {"status": "ok"}
    except Exception as e:
        print(f"  Error: {e}")
        return None


def parse_logs(log_text: str, container: str) -> list[dict]:
    """Extract JSON visualization events from container logs."""
    events = []
    for line in log_text.split("\n"):
        clean = re.sub(r"\x1b\[[0-9;]*m", "", line)
        if '{"event_type"' in clean:
            try:
                event = json.loads(clean[clean.find('{"event_type"'):])
                event["_container"] = container
                events.append(event)
            except json.JSONDecodeError:
                pass
    return events


def main():
    compose_file = "test/large-nat-topology.yaml"
    output_dir = Path("test")

    # Peer port mapping (service name -> HTTP port)
    peers = {
        "peer-a1": 10001, "peer-a2": 10002, "peer-a3": 10003,
        "peer-a4": 10004, "peer-a5": 10005, "peer-a6": 10006,
        "peer-b1": 10007, "peer-b2": 10008, "peer-b3": 10009,
        "peer-b4": 10010, "peer-b5": 10011, "peer-b6": 10012,
        "peer-c1": 10013, "peer-c2": 10014, "peer-c3": 10015,
        "peer-c4": 10016, "peer-c5": 10017, "peer-c6": 10018,
        "peer-d1": 10019, "peer-d2": 10020, "peer-d3": 10021,
        "peer-d4": 10022, "peer-d5": 10023, "peer-d6": 10024,
        "peer-e1": 10025, "peer-e2": 10026, "peer-e3": 10027,
        "peer-e4": 10028, "peer-e5": 10029, "peer-e6": 10030,
        "peer-f1": 10031, "peer-f2": 10032, "peer-f3": 10033,
        "peer-f4": 10034, "peer-f5": 10035, "peer-f6": 10036,
    }

    # Cross-network message routes to test (source -> destinations)
    # These are designed to test multi-hop routing across different paths
    test_routes = [
        # Short paths (1-2 hops expected)
        ("peer-a2", ["peer-a5"]),  # Within network A
        ("peer-b3", ["peer-b6"]),  # Within network B

        # Medium paths (2-3 hops expected)
        ("peer-a6", ["peer-b6"]),  # A leaf -> B leaf (via gateways)
        ("peer-b6", ["peer-c6"]),  # B leaf -> C leaf
        ("peer-c6", ["peer-d6"]),  # C leaf -> D leaf

        # Long paths (3-5 hops expected)
        ("peer-a6", ["peer-d6"]),  # A leaf -> D leaf (3 networks away)
        ("peer-a6", ["peer-f6"]),  # A leaf -> F leaf (opposite side)
        ("peer-b3", ["peer-e4"]),  # Cross-network non-leaf

        # Broadcast-like (one source, multiple destinations)
        ("peer-c1", ["peer-a1", "peer-e1", "peer-f1"]),  # Gateway to gateways
    ]

    print(f"{'='*60}")
    print("CROSS-NETWORK ROUTING TEST")
    print(f"{'='*60}")

    # Start containers
    print("\nStarting 36 containers...")
    subprocess.run(["podman", "compose", "-f", compose_file, "up", "-d"],
                   capture_output=True)

    print("Waiting 15s for network to stabilize...")
    time.sleep(15)

    # Get peer IDs
    print("\nDiscovering peer IDs...")
    peer_ids = {}
    for name, port in peers.items():
        info = http_request(port, "/info")
        if info and info.get("peer_id"):
            peer_ids[name] = info["peer_id"]
            print(f"  {name}: {info['peer_id'][:16]}... ({info.get('peer_count', 0)} peers)")
        else:
            print(f"  {name}: FAILED")

    if len(peer_ids) < 30:
        print(f"\nERROR: Only {len(peer_ids)}/36 peers discovered")
        subprocess.run(["podman", "compose", "-f", compose_file, "down"], capture_output=True)
        sys.exit(1)

    # Send test messages
    print(f"\nSending {sum(len(dests) for _, dests in test_routes)} cross-network messages...")
    msg_count = 0
    for src, destinations in test_routes:
        for dest in destinations:
            if src not in peer_ids or dest not in peer_ids:
                print(f"  SKIP: {src} -> {dest} (peer not found)")
                continue

            msg_count += 1
            msg = f"test_{msg_count}_{src}_to_{dest}"
            print(f"  [{msg_count}] {src} -> {dest}")

            result = http_request(
                peers[src], "/send", "POST",
                {"destination": peer_ids[dest], "message": msg}
            )
            time.sleep(0.5)  # Give time for routing

    print("\nWaiting 10s for message delivery...")
    time.sleep(10)

    # Collect logs
    print("\nCollecting logs...")
    all_events = []
    for name in peers:
        result = subprocess.run(
            ["podman", "logs", name],
            capture_output=True, text=True
        )
        events = parse_logs(result.stdout + result.stderr, name)
        all_events.extend(events)

    all_events.sort(key=lambda e: e.get("timestamp", ""))

    # Analyze results
    print(f"\nTotal events: {len(all_events)}")

    received = [e for e in all_events if e.get("event_type") == "routed_message_received"]
    forwarded = [e for e in all_events if e.get("event_type") == "routed_message_forwarded"]
    failed = [e for e in all_events if e.get("event_type") == "routed_message_failed"]

    print(f"\n{'='*60}")
    print("ROUTING RESULTS")
    print(f"{'='*60}")
    print(f"Messages sent:      {msg_count}")
    print(f"Messages received:  {len(received)}")
    print(f"Messages forwarded: {len(forwarded)}")
    print(f"Messages failed:    {len(failed)}")

    if received:
        hops = [e.get("hops", 0) for e in received]
        print(f"\nHop distribution:")
        for h in sorted(set(hops)):
            count = hops.count(h)
            print(f"  {h} hops: {count} messages")
        print(f"  Average: {sum(hops)/len(hops):.1f} hops")
        print(f"  Max: {max(hops)} hops")

    if failed:
        print(f"\nFailed messages:")
        for e in failed:
            print(f"  msg_id={e.get('message_id')}: {e.get('reason')}")

    # Save events
    events_file = output_dir / "routing_test_events.json"
    with open(events_file, "w") as f:
        json.dump(all_events, f, indent=2, default=str)
    print(f"\nEvents saved: {events_file}")

    # Stop containers
    print("\nStopping containers...")
    subprocess.run(["podman", "compose", "-f", compose_file, "down"], capture_output=True)

    # Summary
    success_rate = len(received) / msg_count * 100 if msg_count > 0 else 0
    print(f"\n{'='*60}")
    print(f"SUCCESS RATE: {success_rate:.1f}% ({len(received)}/{msg_count})")
    print(f"{'='*60}")

    return 0 if success_rate >= 80 else 1


if __name__ == "__main__":
    sys.exit(main())
