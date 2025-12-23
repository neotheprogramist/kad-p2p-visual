#!/usr/bin/env python3
"""Generate compose.yaml files with different P2P network topologies."""

import argparse
import yaml
from dataclasses import dataclass
from pathlib import Path

@dataclass
class Peer:
    name: str
    networks: list[str]
    http_port: int = 8080

def generate_mesh(n: int, base_port: int) -> list[Peer]:
    """Full mesh - all peers on same network, discover via mDNS."""
    return [Peer(f"peer{i+1}", ["p2p"], base_port + i) for i in range(n)]

def generate_star(n: int, base_port: int) -> list[Peer]:
    """Star - central hub connects to all spokes, spokes only connect to hub."""
    spoke_nets = [f"spoke{i+1}" for i in range(n - 1)]
    return [Peer("hub", spoke_nets or ["isolated"], base_port)] + [
        Peer(f"spoke{i+1}", [f"spoke{i+1}"], base_port + 1 + i) for i in range(n - 1)
    ]

def generate_ring(n: int, base_port: int) -> list[Peer]:
    """Ring - each peer connects to next, forming a circle."""
    return [Peer(f"peer{i+1}", [f"ring{i}", f"ring{(i+1) % n}"], base_port + i) for i in range(n)]

def generate_line(n: int, base_port: int) -> list[Peer]:
    """Line - linear chain of peers."""
    def nets(i):
        return [f"link{j}" for j in (i-1, i) if 0 <= j < n-1] or ["isolated"]
    return [Peer(f"peer{i+1}", nets(i), base_port + i) for i in range(n)]

def generate_tree(n: int, base_port: int) -> list[Peer]:
    """Binary tree - root with left/right children recursively."""
    peers, port = [], [0]
    def add(idx, parent_net):
        if idx >= n: return
        nets = ([parent_net] if parent_net else []) + [f"tree{idx}_{s}" for s, c in [("left", 2*idx+1), ("right", 2*idx+2)] if c < n]
        peers.append(Peer(f"node{idx}", nets or ["isolated"], base_port + port[0]))
        port[0] += 1
        add(2*idx+1, f"tree{idx}_left")
        add(2*idx+2, f"tree{idx}_right")
    add(0, None)
    return peers

def generate_clusters(n: int, base_port: int, cluster_size: int = 3) -> list[Peer]:
    """Clusters - groups of peers with inter-cluster links."""
    peers, num_clusters = [], (n + cluster_size - 1) // cluster_size
    for c in range(num_clusters):
        for i in range(c * cluster_size, min((c + 1) * cluster_size, n)):
            nets = [f"cluster{c}"]
            if i == c * cluster_size:
                if c > 0: nets.append(f"bridge{c-1}")
                if c < num_clusters - 1: nets.append(f"bridge{c}")
            peers.append(Peer(f"peer{i+1}", nets, base_port + i))
    return peers

def peers_to_compose(peers: list[Peer], log_level: str = "info", image: str = "localhost/kad-peer") -> dict:
    """Convert peer list to compose.yaml structure."""
    services = {p.name: {
        "image": image, "hostname": p.name,
        "environment": {"RUST_LOG": log_level, "HTTP_ADDR": "0.0.0.0:8080"},
        "ports": [f"{p.http_port}:8080"], "networks": p.networks,
    } for p in peers}
    networks = {net: {"driver": "bridge", "internal": True} for net in sorted({n for p in peers for n in p.networks})}
    return {"services": services, "networks": networks}

def main():
    p = argparse.ArgumentParser(description="Generate P2P network topology compose files")
    p.add_argument("topology", choices=["mesh", "star", "ring", "line", "tree", "clusters"])
    p.add_argument("-n", "--peers", type=int, default=5)
    p.add_argument("-o", "--output", default="compose.yaml")
    p.add_argument("--log-level", default="info")
    p.add_argument("--cluster-size", type=int, default=3)
    p.add_argument("--base-port", type=int, default=10000)
    args = p.parse_args()

    gen = {"mesh": generate_mesh, "star": generate_star, "ring": generate_ring,
           "line": generate_line, "tree": generate_tree,
           "clusters": lambda n, bp: generate_clusters(n, bp, args.cluster_size)}
    peers = gen[args.topology](args.peers, args.base_port)
    compose = peers_to_compose(peers, args.log_level)

    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    with open(args.output, "w") as f:
        yaml.safe_dump(compose, f, sort_keys=False)

    print(f"Generated {args.output}: {args.topology} ({len(peers)} peers)")
    print(f"Networks: {', '.join(compose['networks'])}")
    print(f"Ports: {args.base_port}-{args.base_port + len(peers) - 1}")

if __name__ == "__main__":
    main()
