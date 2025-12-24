#!/usr/bin/env python3
"""Generate compose.yaml files with NAT-based P2P network topologies."""

import argparse
import yaml
from dataclasses import dataclass, field
from pathlib import Path

@dataclass
class Home:
    """Private network with gateway and peers."""
    id: int
    name: str
    peers: list[str] = field(default_factory=list)

    @property
    def subnet(self) -> str: return f"192.168.{self.id}.0/24"
    @property
    def gateway_ip(self) -> str: return f"192.168.{self.id}.254"
    @property
    def gateway_internet_ip(self) -> str: return f"10.0.0.{100 + self.id}"
    @property
    def network_name(self) -> str: return f"home{self.id}"
    @property
    def gateway_name(self) -> str: return f"gateway{self.id}"

    def peer_ip(self, idx: int) -> str: return f"192.168.{self.id}.{10 + idx}"


def make_topology(n: int, num_bootstrap: int, name_fn) -> tuple[int, list[Home]]:
    """Create topology with given bootstrap count and peer naming function."""
    return num_bootstrap, [Home(i + 1, name_fn(i), [name_fn(i)]) for i in range(n)]


TOPOLOGIES = {
    "mesh": lambda n: make_topology(n, max(1, n // 3), lambda i: f"peer{i+1}"),
    "star": lambda n: make_topology(n, max(2, n // 2), lambda i: "hub" if i == 0 else f"spoke{i}"),
    "ring": lambda n: make_topology(n, max(1, n // 4), lambda i: f"ring{i+1}"),
    "line": lambda n: make_topology(n, max(1, n // 5), lambda i: f"line{i+1}"),
    "tree": lambda n: make_topology(n, max(1, n // 4), lambda i: f"node{i}"),
    "clusters": lambda n: make_topology(n, max(1, (n + 2) // 3), lambda i: f"c{i//3}p{i+1}"),
}


def topology_to_compose(num_bootstrap: int, homes: list[Home], base_port: int, log_level: str, peer_image: str, gateway_image: str) -> dict:
    """Convert topology to compose.yaml structure."""
    services, networks = {}, {"internet": {"driver": "bridge", "ipam": {"config": [{"subnet": "10.0.0.0/24", "gateway": "10.0.0.1"}]}}}
    port = base_port
    bootstrap_addrs = ",".join(f"/ip4/10.0.0.{10+i}/udp/9000/quic-v1" for i in range(num_bootstrap))

    # Bootstrap nodes
    for i in range(num_bootstrap):
        services[f"bootstrap{i+1}"] = {
            "image": peer_image, "hostname": f"bootstrap{i+1}",
            "environment": {"RUST_LOG": f"{log_level},libp2p_gossipsub=debug,kad_peer=debug", "HTTP_ADDR": "0.0.0.0:8080", "LISTEN_ADDR": "/ip4/0.0.0.0/udp/9000/quic-v1"},
            "ports": [f"{port}:8080"], "networks": {"internet": {"ipv4_address": f"10.0.0.{10+i}"}}, "cap_add": ["NET_ADMIN"],
        }
        port += 1

    # Home networks with gateways and peers
    for home in homes:
        networks[home.network_name] = {"driver": "bridge", "internal": True, "ipam": {"config": [{"subnet": home.subnet}]}}
        services[home.gateway_name] = {
            "image": gateway_image, "hostname": home.gateway_name, "privileged": True,
            "cap_add": ["NET_ADMIN", "SYS_ADMIN"], "sysctls": {"net.ipv4.ip_forward": 1, "net.ipv4.conf.all.forwarding": 1},
            "networks": {"internet": {"ipv4_address": home.gateway_internet_ip}, home.network_name: {"ipv4_address": home.gateway_ip}},
        }
        for idx, peer in enumerate(home.peers):
            services[peer] = {
                "image": peer_image, "hostname": peer, "depends_on": [home.gateway_name] + [f"bootstrap{i+1}" for i in range(num_bootstrap)],
                "environment": {"RUST_LOG": f"{log_level},libp2p_gossipsub=debug,kad_peer=debug", "HTTP_ADDR": "0.0.0.0:8080", "BOOTSTRAP_PEERS": bootstrap_addrs},
                "ports": [f"{port}:8080"], "networks": {home.network_name: {"ipv4_address": home.peer_ip(idx)}}, "cap_add": ["NET_ADMIN"],
                "entrypoint": ["/bin/sh", "-c", f"ip route add default via {home.gateway_ip} && exec /usr/local/bin/peer"],
            }
            port += 1

    return {"services": services, "networks": networks}


def main():
    p = argparse.ArgumentParser(description="Generate NAT-based P2P network topology compose files")
    p.add_argument("topology", choices=list(TOPOLOGIES.keys()))
    p.add_argument("-n", "--homes", type=int, default=5, help="Number of home networks")
    p.add_argument("-o", "--output", default="compose.yaml")
    p.add_argument("--log-level", default="info")
    p.add_argument("--base-port", type=int, default=10000)
    p.add_argument("--peer-image", default="localhost/kad-peer")
    p.add_argument("--gateway-image", default="localhost/nat-gateway")
    args = p.parse_args()

    num_bootstrap, homes = TOPOLOGIES[args.topology](args.homes)
    compose = topology_to_compose(num_bootstrap, homes, args.base_port, args.log_level, args.peer_image, args.gateway_image)

    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    with open(args.output, "w") as f:
        yaml.safe_dump(compose, f, sort_keys=False)

    total = num_bootstrap + len(homes)
    print(f"Generated {args.output}: {args.topology} ({num_bootstrap} bootstrap, {len(homes)} homes, {total} total)")


if __name__ == "__main__":
    main()
