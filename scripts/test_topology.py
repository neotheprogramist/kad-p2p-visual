#!/usr/bin/env python3
"""Test P2P network topology using the HTTP API."""

import argparse, json, sys, time, urllib.request
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone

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
                return json.loads(r.read())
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

        for p in healthy: self._request(p.port, "/events?clear=true")
        sender, msg = healthy[0], f"test_{datetime.now(timezone.utc).isoformat()}"
        print(f"  Sending from [{sender.port}]: {msg[:50]}...")

        if not self._request(sender.port, "/publish", "POST", {"message": msg}):
            print("  Failed to send!"); return 0, len(healthy) - 1

        time.sleep(1.0)
        received = 0
        for p in healthy[1:]:
            events = self._request(p.port, "/events") or {}
            got = any(e.get("event_type") == "gossipsub_message" for e in events.get("events", []))
            received += got
            print(f"  [{p.port}] {'RECEIVED' if got else 'NOT RECEIVED'}")
        print(f"\nReceived by {received}/{len(healthy)-1} peers")
        return received, len(healthy) - 1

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

    def generate_network_graph(self) -> dict:
        nodes, edges, seen = [], [], set()
        for p in self.peers.values():
            if not p.healthy: continue
            nodes.append({"id": p.peer_id, "port": p.port, "label": f":{p.port}"})
            for c in p.connected_peers:
                cid = c.get("peer_id", "")
                key = tuple(sorted([p.peer_id, cid]))
                if cid and key not in seen:
                    seen.add(key)
                    edges.append({"source": p.peer_id, "target": cid, "xor_distance": c.get("xor_distance", "")[:16]})
        return {"nodes": nodes, "edges": edges}

    def generate_html_visualization(self, output_file: str):
        g = self.generate_network_graph()
        html = f'''<!DOCTYPE html>
<html><head><title>P2P Topology</title>
<script src="https://d3js.org/d3.v7.min.js"></script>
<style>
body{{font-family:Arial;margin:0;padding:20px;background:#1a1a2e;color:#eee}}
h1{{text-align:center}}#graph{{width:100%;height:600px;border:1px solid #333;background:#16213e}}
.node circle{{fill:#0f4c75;stroke:#3282b8;stroke-width:2}}.node text{{fill:#bbe1fa;font-size:12px}}
.link{{stroke:#3282b8;stroke-opacity:0.6;stroke-width:2}}
#events{{max-height:300px;overflow-y:auto;background:#16213e;padding:10px;margin-top:20px}}
.event{{font-family:monospace;font-size:11px;padding:2px 0;border-bottom:1px solid #333}}
</style></head><body>
<h1>P2P Network - {len(g["nodes"])} Peers</h1><div id="graph"></div>
<h2>Events</h2><div id="events"></div>
<script>
const nodes={json.dumps(g["nodes"])},links={json.dumps(g["edges"])},events={json.dumps(self.events[-100:])};
const width=document.getElementById("graph").clientWidth,height=600;
const svg=d3.select("#graph").append("svg").attr("width",width).attr("height",height);
const sim=d3.forceSimulation(nodes).force("link",d3.forceLink(links).id(d=>d.id).distance(150))
  .force("charge",d3.forceManyBody().strength(-300)).force("center",d3.forceCenter(width/2,height/2));
const link=svg.append("g").selectAll("line").data(links).enter().append("line").attr("class","link");
const node=svg.append("g").selectAll("g").data(nodes).enter().append("g").attr("class","node")
  .call(d3.drag().on("start",(e,d)=>{{if(!e.active)sim.alphaTarget(0.3).restart();d.fx=d.x;d.fy=d.y}})
  .on("drag",(e,d)=>{{d.fx=e.x;d.fy=e.y}}).on("end",(e,d)=>{{if(!e.active)sim.alphaTarget(0);d.fx=d.fy=null}}));
node.append("circle").attr("r",25);node.append("text").attr("dy",4).attr("text-anchor","middle").text(d=>d.label);
sim.on("tick",()=>{{link.attr("x1",d=>d.source.x).attr("y1",d=>d.source.y).attr("x2",d=>d.target.x).attr("y2",d=>d.target.y);
  node.attr("transform",d=>`translate(${{d.x}},${{d.y}})`)}});
events.forEach(e=>{{const div=document.createElement("div");div.className="event";
  div.textContent=`[${{e.timestamp?.split("T")[1]?.split(".")[0]||""}}] ${{e.event_type}}`;
  document.getElementById("events").appendChild(div)}});
</script></body></html>'''
        with open(output_file, "w") as f: f.write(html)
        print(f"\nVisualization saved to {output_file}")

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
        results["graph"] = self.generate_network_graph()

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
    p.add_argument("--html", help="Output HTML visualization")
    p.add_argument("--discover-only", action="store_true")
    p.add_argument("--wait", type=float, default=0)
    args = p.parse_args()

    if args.wait > 0:
        print(f"Waiting {args.wait}s..."); time.sleep(args.wait)

    tester = TopologyTester(args.base_port, args.num_peers, args.host)
    if args.discover_only:
        tester.discover_peers(); return

    results = tester.run_all_tests()
    if args.html: tester.generate_html_visualization(args.html)
    if args.output:
        with open(args.output, "w") as f: json.dump(results, f, indent=2, default=str)
        print(f"\nResults saved to {args.output}")

    sys.exit(0 if all(t["pass"] for t in results.get("tests", {}).values()) else 1)

if __name__ == "__main__":
    main()
