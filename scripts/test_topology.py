#!/usr/bin/env python3
"""Test P2P network topology using the HTTP API."""

import argparse, json, sys, time, urllib.request
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

@dataclass
class PeerInfo:
    port: int
    peer_id: str = ""
    peer_count: int = 0
    connected_peers: list = field(default_factory=list)
    healthy: bool = False

class TopologyTester:
    def __init__(self, base_port: int, num_peers: int, host: str = "localhost"):
        self.host, self.base_port, self.num_peers = host, base_port, num_peers
        self.peers: dict[int, PeerInfo] = {}
        self.events: list[dict] = []

    def _request(self, port: int, path: str, method: str = "GET", data: dict | None = None):
        try:
            req = urllib.request.Request(f"http://{self.host}:{port}{path}", method=method)
            if data:
                req.add_header("Content-Type", "application/json")
                req.data = json.dumps(data).encode()
            with urllib.request.urlopen(req, timeout=5) as r:
                body = r.read()
                return json.loads(body) if body else {"status": "ok", "code": r.status}
        except: return None

    def _header(self, title: str):
        print(f"\n{'='*60}\n{title}\n{'='*60}")

    def discover_peers(self) -> int:
        self._header("PEER DISCOVERY")
        healthy = 0
        for i in range(self.num_peers):
            port = self.base_port + i
            h = self._request(port, "/healthz")
            if h and h.get("status") == "ok":
                info = self._request(port, "/info") or {}
                peers = self._request(port, "/peers") or {}
                self.peers[port] = PeerInfo(port, info.get("peer_id", ""), info.get("peer_count", 0),
                                            peers.get("peers", []), True)
                healthy += 1
                print(f"  [{port}] {self.peers[port].peer_id[:16]}... - {self.peers[port].peer_count} peers")
            else:
                self.peers[port] = PeerInfo(port)
                print(f"  [{port}] UNHEALTHY")
        print(f"\nDiscovered {healthy}/{self.num_peers} healthy peers")
        return healthy

    def check_connectivity(self) -> tuple[int, int]:
        self._header("CONNECTIVITY CHECK")
        healthy = [p for p in self.peers.values() if p.healthy]
        if not healthy:
            print("  No healthy peers!"); return 0, 0
        expected, full = len(healthy) - 1, 0
        for p in healthy:
            ok = p.peer_count >= expected
            full += ok
            print(f"  [{p.port}] {'FULL' if ok else f'PARTIAL ({p.peer_count}/{expected})'}")
        avg = sum(p.peer_count for p in healthy) / len(healthy)
        print(f"\nAvg connections: {avg:.1f}, Fully connected: {full}/{len(healthy)}")
        return full, len(healthy)

    def test_message_propagation(self) -> tuple[int, int]:
        self._header("MESSAGE PROPAGATION TEST")
        healthy = [p for p in self.peers.values() if p.healthy]
        if len(healthy) < 2:
            print("  Need at least 2 healthy peers"); return 0, 0

        total_received, total_expected = 0, 0
        for sender in healthy:
            # Clear events on all peers
            for p in healthy:
                self._request(p.port, "/events?clear=true")

            msg = f"test_from_{sender.port}_{datetime.now(timezone.utc).isoformat()}"
            print(f"\n  [{sender.port}] Sending: {msg[:40]}...")

            if not self._request(sender.port, "/publish", "POST", {"message": msg}):
                print(f"    FAILED to send!")
                total_expected += len(healthy) - 1
                continue

            time.sleep(0.5)
            receivers = [p for p in healthy if p.port != sender.port]
            received = 0
            for p in receivers:
                events = self._request(p.port, "/events") or {}
                got = any(e.get("event_type") == "gossipsub_message" for e in events.get("events", []))
                received += got
                status = "OK" if got else "MISS"
                print(f"    [{p.port}] {status}")

            total_received += received
            total_expected += len(receivers)
            print(f"    Result: {received}/{len(receivers)}")

        print(f"\nTotal: {total_received}/{total_expected} messages received")
        return total_received, total_expected

    def collect_events(self) -> list[dict]:
        self._header("EVENT COLLECTION")
        all_events = []
        for p in self.peers.values():
            if not p.healthy: continue
            events = self._request(p.port, "/events") or {}
            for e in events.get("events", []):
                e["_source_port"] = p.port
                all_events.append(e)
        all_events.sort(key=lambda e: e.get("timestamp", ""))
        counts = Counter(e.get("event_type", "unknown") for e in all_events)
        print(f"  Total: {len(all_events)}")
        for t, c in sorted(counts.items()): print(f"    {t}: {c}")
        self.events = all_events
        return all_events

    def run_all_tests(self) -> dict:
        print(f"\n{'#'*60}\n# TOPOLOGY TEST - {self.num_peers} peers @ {self.host}:{self.base_port}\n{'#'*60}")
        results = {"timestamp": datetime.now(timezone.utc).isoformat(),
                   "config": {"host": self.host, "base_port": self.base_port, "num_peers": self.num_peers}, "tests": {}}

        healthy = self.discover_peers()
        results["tests"]["discovery"] = {"healthy": healthy, "total": self.num_peers, "pass": healthy == self.num_peers}
        if healthy == 0:
            print("\nNo healthy peers - aborting"); return results

        full, total = self.check_connectivity()
        results["tests"]["connectivity"] = {"fully_connected": full, "total": total, "pass": full == total}

        recv, exp = self.test_message_propagation()
        results["tests"]["message_propagation"] = {"received": recv, "expected": exp, "pass": recv == exp}

        results["events"] = self.collect_events()

        self._header("SUMMARY")
        all_pass = all(t["pass"] for t in results["tests"].values())
        for name, t in results["tests"].items():
            print(f"  {name}: {'PASS' if t['pass'] else 'FAIL'}")
        print(f"\nOverall: {'PASS' if all_pass else 'FAIL'}")
        return results

def main():
    p = argparse.ArgumentParser(description="Test P2P network topology via HTTP API")
    p.add_argument("-n", "--num-peers", type=int, required=True)
    p.add_argument("--base-port", type=int, default=10000)
    p.add_argument("--host", default="localhost")
    p.add_argument("-o", "--output", help="Output JSON file")
    p.add_argument("--discover-only", action="store_true")
    p.add_argument("--wait", type=float, default=0)
    args = p.parse_args()

    if args.wait > 0:
        print(f"Waiting {args.wait}s..."); time.sleep(args.wait)

    tester = TopologyTester(args.base_port, args.num_peers, args.host)
    if args.discover_only:
        tester.discover_peers(); return

    results = tester.run_all_tests()
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        with open(args.output, "w") as f: json.dump(results, f, indent=2, default=str)
        print(f"\nResults saved to {args.output}")

    sys.exit(0 if all(t["pass"] for t in results.get("tests", {}).values()) else 1)

if __name__ == "__main__":
    main()
